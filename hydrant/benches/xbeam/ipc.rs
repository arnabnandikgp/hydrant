//! Two ways for one producer to reach reader processes that are not a shared journal: iceoryx2's zero-copy publish-subscribe, where every reader has its own queue of offsets into the publisher's shared memory, and one Unix stream socket per reader, the naive fan-out that writes every message once per reader.

use {
    crate::{
        ChildArgs,
        child::{self, Children},
        common::{Header, Mode, ShmDir, Sink, Stall, Tally, checksum, now_ns},
        journal::child_args,
    },
    iceoryx2::{
        port::{
            BackpressureAction, BackpressureInfo, listener::Listener, notifier::Notifier,
            publisher::Publisher,
        },
        prelude::*,
    },
    std::{
        collections::HashMap,
        hint::spin_loop,
        io::{ErrorKind, Read, Write},
        os::{
            fd::AsRawFd,
            unix::net::{UnixListener, UnixStream},
        },
        path::Path as FsPath,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    },
};

/// How long a blocked reader sleeps at most before it looks again, as hydrant's port does.
const LONGEST_PARK: Duration = Duration::from_millis(10);

// ---------------------------------------------------------------------------------------------
// iceoryx2
// ---------------------------------------------------------------------------------------------

/// The arguments of an iceoryx2 reader process.
#[derive(clap::Args)]
pub struct IoxArgs {
    #[command(flatten)]
    base: ChildArgs,
    /// The run's file prefix, also the prefix of its POSIX shared memory objects
    #[arg(long)]
    prefix: String,
    #[arg(long)]
    capacity: usize,
    #[arg(long)]
    readers: usize,
    #[arg(long)]
    overflow: bool,
    /// The subscriber's port name, by which the producer tells its readers apart
    #[arg(long)]
    name: String,
}

/// Everything iceoryx2 creates goes under the run's directory, and its shared memory objects carry the run's own prefix, so that the run can remove what a crash leaves.
fn iox_config(root: &FsPath, prefix: &str) -> Config {
    let mut config = Config::default();
    let root = format!("{}/", root.display());
    config
        .global
        .set_root_path(&Path::new(root.as_bytes()).expect("a root path iceoryx2 accepts"));
    config.global.prefix = FileName::new(prefix.as_bytes()).expect("a prefix iceoryx2 accepts");
    config
}

fn iox_node(root: &FsPath, prefix: &str) -> Node<ipc::Service> {
    set_log_level_from_env_or(LogLevel::Fatal);
    NodeBuilder::new()
        .config(&iox_config(root, prefix))
        .signal_handling_mode(SignalHandlingMode::Disabled)
        .create::<ipc::Service>()
        .expect("an iceoryx2 node")
}

const DATA: &str = "xbeam/data";
const WAKE: &str = "xbeam/wake";

type IoxService =
    iceoryx2::service::port_factory::publish_subscribe::PortFactory<ipc::Service, [u8], ()>;
type IoxEvent = iceoryx2::service::port_factory::event::PortFactory<ipc::Service>;

fn iox_services(
    node: &Node<ipc::Service>,
    capacity: usize,
    readers: usize,
    overflow: bool,
) -> (IoxService, IoxEvent) {
    let data = node
        .service_builder(&DATA.try_into().unwrap())
        .publish_subscribe::<[u8]>()
        .enable_safe_overflow(overflow)
        .history_size(0)
        .subscriber_max_buffer_size(capacity)
        .subscriber_max_borrowed_samples(1)
        .max_subscribers(readers)
        .max_publishers(1)
        .max_nodes(readers + 1)
        .open_or_create()
        .expect("the iceoryx2 data service");
    let wake = node
        .service_builder(&WAKE.try_into().unwrap())
        .event()
        .max_listeners(readers)
        .max_notifiers(1)
        .max_nodes(readers + 1)
        .open_or_create()
        .expect("the iceoryx2 event service");
    (data, wake)
}

/// Readers as processes, each with its own iceoryx2 subscriber of `capacity` samples. With `overflow` a full subscriber loses its oldest sample and the publisher never waits; without it a full subscriber refuses the newest, which the publisher waits out when lossless and drops for that reader otherwise.
pub struct Iceoryx2 {
    publisher: Publisher<ipc::Service, [u8], ()>,
    notifier: Option<Notifier<ipc::Service>>,
    retry: Arc<AtomicBool>,
    refused: Arc<Mutex<HashMap<u128, u64>>>,
    ids: Vec<u128>,
    children: Children,
    footprint: usize,
    readers: usize,
    // dropped in this order: the ports, then the services and the node, then the directory
    _data: IoxService,
    _wake: IoxEvent,
    _node: Node<ipc::Service>,
    _shm: ShmObjects,
    _dir: ShmDir,
}

/// The run's POSIX shared memory objects, removed when dropped if iceoryx2 left any: under `/dev/shm` on Linux, and on macOS the state files iceoryx2 keeps beside them under `/tmp`.
struct ShmObjects(String);

impl Drop for ShmObjects {
    fn drop(&mut self) {
        let dir = if cfg!(target_os = "linux") {
            "/dev/shm"
        } else {
            "/tmp"
        };
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().starts_with(&self.0) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// iceoryx2 refuses a Unix socket name longer than this, and names a listener's socket `<root><prefix><30 digits>.event`.
const SOCKET_NAME: usize = 108;
const EVENT_NAME: usize = 30 + ".event".len();

impl Iceoryx2 {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
        overflow: bool,
    ) -> Self {
        let dir = ShmDir::new("iox");
        let prefix = format!("xb{}_", std::process::id());
        assert!(
            dir.0.as_os_str().len() + 1 + prefix.len() + EVENT_NAME < SOCKET_NAME,
            "{} is too long a directory for iceoryx2's sockets: set XBEAM_SHM to a shorter one",
            dir.0.display()
        );
        let shm = ShmObjects(prefix.clone());
        let readers = cpus.len();
        let node = iox_node(&dir.0, &prefix);
        let (data, wake) = iox_services(&node, capacity, readers, overflow);
        let retry = Arc::new(AtomicBool::new(true));
        let refused = Arc::new(Mutex::new(HashMap::<u128, u64>::new()));
        let publisher = {
            let (retry, refused) = (Arc::clone(&retry), Arc::clone(&refused));
            data.publisher_builder()
                .initial_max_slice_len(size)
                .allocation_strategy(AllocationStrategy::Static)
                .max_loaned_samples(1)
                .backpressure_strategy(BackpressureStrategy::DiscardData)
                .set_backpressure_handler(move |info: &BackpressureInfo| {
                    if retry.load(Ordering::Relaxed) {
                        return BackpressureAction::Retry;
                    }
                    *refused
                        .lock()
                        .unwrap()
                        .entry(info.receiver_port_id)
                        .or_default() += 1;
                    BackpressureAction::DiscardData
                })
                .create()
                .expect("an iceoryx2 publisher")
        };
        let notifier = (mode == Mode::Block).then(|| {
            wake.notifier_builder()
                .create()
                .expect("an iceoryx2 notifier")
        });
        let children = Children::spawn(
            cpus.iter()
                .zip(stall)
                .enumerate()
                .map(|(index, (cpu, stall))| {
                    let mut args = child_args("iox-reader", &dir.0, mode, *cpu, *stall);
                    args.extend([
                        "--prefix".to_owned(),
                        prefix.clone(),
                        "--capacity".to_owned(),
                        capacity.to_string(),
                        "--readers".to_owned(),
                        readers.to_string(),
                        "--name".to_owned(),
                        format!("r{index}"),
                    ]);
                    if overflow {
                        args.push("--overflow".to_owned());
                    }
                    args
                })
                .collect(),
        );
        let mut by_name = HashMap::new();
        data.dynamic_config().list_subscribers(|details| {
            by_name.insert(
                details.subscriber_name.as_str().to_owned(),
                details.subscriber_id.value(),
            );
            CallbackProgression::Continue
        });
        let ids = (0..readers)
            .map(|index| by_name[&format!("r{index}")])
            .collect();
        Self {
            publisher,
            notifier,
            retry,
            refused,
            ids,
            children,
            // a reader that keeps up hands each sample back at once, so the publisher cycles through about one subscriber's worth of samples
            footprint: capacity * size,
            readers,
            _data: data,
            _wake: wake,
            _node: node,
            _shm: shm,
            _dir: dir,
        }
    }

    fn send(&self, msg: &[u8]) -> usize {
        let sample = self
            .publisher
            .loan_slice_uninit(msg.len())
            .expect("a free sample");
        let delivered = sample.write_from_slice(msg).send().expect("a send");
        if let Some(notifier) = &self.notifier {
            notifier.notify().expect("a notify");
        }
        delivered
    }
}

impl Sink for Iceoryx2 {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        self.retry.store(lossless, Ordering::Relaxed);
        let delivered = self.send(msg);
        self.readers.saturating_sub(delivered) as u64
    }

    fn drops(&self) -> Vec<u64> {
        let refused = self.refused.lock().unwrap();
        self.ids
            .iter()
            .map(|id| refused.get(id).copied().unwrap_or(0))
            .collect()
    }

    fn footprint(&self) -> usize {
        self.footprint
    }

    fn finish(self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.retry.store(true, Ordering::Relaxed);
        self.send(msg);
        let Self {
            publisher,
            notifier,
            children,
            ..
        } = *self;
        let tallies = children.collect();
        drop((publisher, notifier));
        tallies
    }
}

/// The reader process of [`Iceoryx2`]: reads each sample in place in the publisher's memory.
pub fn iox_reader_main(args: &IoxArgs) {
    let base = &args.base;
    hydrant::pin::current_thread(base.cpu);
    let node = iox_node(&base.path, &args.prefix);
    let (data, wake) = iox_services(&node, args.capacity, args.readers, args.overflow);
    let subscriber = data
        .subscriber_builder()
        .buffer_size(args.capacity)
        .name(&PortName::new(&args.name).unwrap())
        .create()
        .expect("an iceoryx2 subscriber");
    let listener: Option<Listener<ipc::Service>> = (base.mode == Mode::Block).then(|| {
        wake.listener_builder()
            .create()
            .expect("an iceoryx2 listener")
    });
    let mut tally = Tally::new(base.stall());
    child::ready();
    loop {
        match subscriber.receive().expect("a receive") {
            Some(sample) => {
                let bytes = sample.payload();
                tally.sum ^= checksum(bytes);
                let header = Header::read(bytes);
                drop(sample);
                if tally.on_message(header, now_ns()) {
                    break;
                }
            }
            None => match &listener {
                None => spin_loop(),
                Some(listener) => {
                    listener
                        .timed_wait(|_| {}, LONGEST_PARK)
                        .expect("a listener wait");
                }
            },
        }
    }
    child::report(&tally);
    drop((listener, subscriber, wake, data, node));
}

// ---------------------------------------------------------------------------------------------
// Unix-domain stream sockets
// ---------------------------------------------------------------------------------------------

const LEN: usize = 4;

/// One reader's socket on the producer's side, with what is left of a message the socket took only in part.
struct Conn {
    stream: UnixStream,
    pending: Vec<u8>,
    refused: u64,
}

impl Conn {
    /// Writes what it can without waiting; returns how many bytes of `bytes` the socket took.
    fn write_some(&mut self, bytes: &[u8]) -> usize {
        let mut done = 0;
        while done < bytes.len() {
            match self.stream.write(&bytes[done..]) {
                Ok(0) => panic!("a reader socket closed"),
                Ok(n) => done += n,
                Err(error) if error.kind() == ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => panic!("a reader socket write: {error}"),
            }
        }
        done
    }

    fn wait_writable(&self) {
        let mut poll = libc::pollfd {
            fd: self.stream.as_raw_fd(),
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: `poll` is one live pollfd
        unsafe { libc::poll(&mut poll, 1, LONGEST_PARK.as_millis() as i32) };
    }

    /// Finishes the message the socket took in part, waiting when `lossless`; says whether it is finished.
    fn flush(&mut self, lossless: bool) -> bool {
        while !self.pending.is_empty() {
            let pending = std::mem::take(&mut self.pending);
            let done = self.write_some(&pending);
            self.pending = pending[done..].to_vec();
            if self.pending.is_empty() {
                break;
            }
            if !lossless {
                return false;
            }
            self.wait_writable();
        }
        true
    }

    /// Sends one framed message; a message the socket takes in part is finished first on the next send, since the stream cannot skip it. Returns false if this reader misses it.
    fn send(&mut self, frame: &[u8], lossless: bool) -> bool {
        if !self.flush(lossless) {
            self.refused += 1;
            return false;
        }
        let mut done = 0;
        loop {
            done += self.write_some(&frame[done..]);
            if done == frame.len() {
                return true;
            }
            if done > 0 && !lossless {
                self.pending = frame[done..].to_vec();
                return true;
            }
            if !lossless {
                self.refused += 1;
                return false;
            }
            self.wait_writable();
        }
    }
}

fn set_buffer(fd: i32, option: libc::c_int, bytes: usize) -> usize {
    let value = bytes.min(i32::MAX as usize) as libc::c_int;
    let len = size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `value` is a live c_int of `len` bytes
    unsafe {
        libc::setsockopt(fd, libc::SOL_SOCKET, option, (&raw const value).cast(), len);
    }
    let mut actual: libc::c_int = 0;
    let mut actual_len = len;
    // SAFETY: `actual` is a live c_int of `actual_len` bytes
    unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            option,
            (&raw mut actual).cast(),
            &mut actual_len,
        );
    }
    actual as usize
}

/// Readers as processes, each on its own Unix stream socket: the producer writes every message once per reader, and the kernel copies it into that socket and again into the reader's buffer. A reader whose socket is full makes the producer wait when lossless and miss that reader otherwise.
pub struct Uds {
    conns: Vec<Conn>,
    frame: Vec<u8>,
    children: Children,
    footprint: usize,
    _dir: ShmDir,
}

impl Uds {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let dir = ShmDir::new("uds");
        let paths: Vec<_> = (0..cpus.len())
            .map(|index| dir.0.join(format!("r{index}.sock")))
            .collect();
        let listeners: Vec<UnixListener> = paths
            .iter()
            .map(|path| UnixListener::bind(path).expect("a socket file"))
            .collect();
        let children = Children::spawn(
            cpus.iter()
                .zip(stall)
                .zip(&paths)
                .map(|((cpu, stall), path)| child_args("uds-reader", path, mode, *cpu, *stall))
                .collect(),
        );
        let want = capacity * (size + LEN);
        let mut footprint = 0;
        let conns = listeners
            .iter()
            .map(|listener| {
                let (stream, _) = listener.accept().expect("a reader connection");
                stream.set_nonblocking(true).unwrap();
                footprint = set_buffer(stream.as_raw_fd(), libc::SO_SNDBUF, want);
                crate::res::register_socket(stream.as_raw_fd());
                Conn {
                    stream,
                    pending: Vec::new(),
                    refused: 0,
                }
            })
            .collect();
        Self {
            conns,
            frame: Vec::with_capacity(size + LEN),
            children,
            footprint,
            _dir: dir,
        }
    }
}

impl Sink for Uds {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        self.frame.clear();
        self.frame
            .extend_from_slice(&(msg.len() as u32).to_le_bytes());
        self.frame.extend_from_slice(msg);
        let frame = &self.frame;
        self.conns
            .iter_mut()
            .map(|conn| u64::from(!conn.send(frame, lossless)))
            .sum()
    }

    fn drops(&self) -> Vec<u64> {
        self.conns.iter().map(|conn| conn.refused).collect()
    }

    fn footprint(&self) -> usize {
        self.footprint
    }

    fn finish(mut self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        self.publish(msg, true);
        let Self {
            conns, children, ..
        } = *self;
        let tallies = children.collect();
        crate::res::forget_sockets();
        drop(conns);
        tallies
    }
}

/// The length of the message at `start` if all of it is in `buf[..end]`; grows `buf` when the message would not fit.
fn whole(buf: &mut Vec<u8>, start: usize, end: usize) -> Option<usize> {
    if end - start < LEN {
        return None;
    }
    let len = u32::from_le_bytes(buf[start..start + LEN].try_into().unwrap()) as usize;
    if LEN + len > buf.len() {
        buf.resize((LEN + len).next_power_of_two(), 0);
    }
    (end - start >= LEN + len).then_some(len)
}

/// The reader process of [`Uds`]: reads the stream into its own buffer, as many messages as one read returns, and counts each.
pub fn uds_reader_main(path: &FsPath, mode: Mode, cpu: Option<usize>, stall: Option<Stall>) {
    hydrant::pin::current_thread(cpu);
    let mut stream = UnixStream::connect(path).expect("the producer's socket");
    stream.set_nonblocking(mode == Mode::Spin).unwrap();
    let mut tally = Tally::new(stall);
    let mut buf = vec![0u8; 1 << 20];
    let (mut start, mut end) = (0usize, 0usize);
    child::ready();
    'read: loop {
        // every whole message in the buffer
        while let Some(len) = whole(&mut buf, start, end) {
            let bytes = &buf[start + LEN..start + LEN + len];
            tally.sum ^= checksum(bytes);
            let header = Header::read(bytes);
            start += LEN + len;
            if tally.on_message(header, now_ns()) {
                break 'read;
            }
        }
        if start == end {
            (start, end) = (0, 0);
        } else if buf.len() - end < buf.len() / 4 {
            buf.copy_within(start..end, 0);
            (start, end) = (0, end - start);
        }
        if end == buf.len() {
            buf.copy_within(start..end, 0);
            (start, end) = (0, end - start);
        }
        match stream.read(&mut buf[end..]) {
            Ok(0) => break,
            Ok(n) => end += n,
            Err(error) if error.kind() == ErrorKind::WouldBlock => spin_loop(),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => panic!("a socket read: {error}"),
        }
    }
    child::report(&tally);
}
