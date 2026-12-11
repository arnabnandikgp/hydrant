use {
    super::{
        Retire,
        budget::{Counted, RecordBudget},
        crypto_info::{Cipher, CryptoInfo},
        handshake::Negotiated,
    },
    std::{
        io::{self, IoSlice},
        mem::{self, MaybeUninit},
        net::{Ipv4Addr, TcpListener, TcpStream as StdTcpStream},
        os::fd::{AsRawFd, RawFd},
        pin::Pin,
        rc::Rc,
        task::{Context, Poll, ready},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, Interest, ReadBuf},
        net::TcpStream,
        time::{Sleep, sleep},
    },
};

const ULP: &[u8] = b"tls";
const CONTENT_ALERT: u8 = 21;
const CONTENT_HANDSHAKE: u8 = 22;
const CONTENT_APPLICATION_DATA: u8 = 23;
const HANDSHAKE_KEY_UPDATE: u8 = 24;
const HANDSHAKE_TYPE_AT: usize = 0;
const ALERT_DESCRIPTION_AT: usize = 1;
const ALERT_WARNING: u8 = 1;
const ALERT_CLOSE_NOTIFY: u8 = 0;
const CLOSE_NOTIFY: [u8; 2] = [ALERT_WARNING, ALERT_CLOSE_NOTIFY];
const CONTROL_WORDS: usize = 4;
const DISCARD_BUFFER_LEN: usize = 4096;
const RECORD_LIMIT_REACHED: &str =
    "the AES-GCM key reached its record limit; the connection was closed with close_notify";
const KEY_UPDATE_OUTLIVED: &str = "the peer sent a KeyUpdate, after which the kernel can read nothing more, and did not close in time";

pub fn probe() -> io::Result<Vec<Cipher>> {
    let mut supported = Vec::new();
    let mut refusal = None;
    for cipher in Cipher::ALL {
        match probe_cipher(cipher) {
            Ok(()) => supported.push(cipher),
            Err(error) => refusal = Some(error),
        }
    }
    match refusal {
        Some(error) if supported.is_empty() => Err(io::Error::new(
            error.kind(),
            format!(
                "kernel TLS is unavailable ({error}); TLS needs Linux 5.1 or later with the tls module loaded (modprobe tls)"
            ),
        )),
        _ => Ok(supported),
    }
}

fn probe_cipher(cipher: Cipher) -> io::Result<()> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let _client = StdTcpStream::connect(listener.local_addr()?)?;
    let (served, _) = listener.accept()?;
    let info = CryptoInfo::probe(cipher);
    enable(served.as_raw_fd(), &info, &info)
        .map_err(|error| io::Error::new(error.kind(), format!("TLS 1.3 {cipher:?}: {error}")))
}

pub fn install(
    negotiated: Negotiated,
    aes_gcm_records: u64,
    linger: Duration,
    retire: Rc<dyn Retire>,
) -> io::Result<KtlsStream> {
    let tx = CryptoInfo::of(negotiated.version, &negotiated.secrets.tx)?;
    let rx = CryptoInfo::of(negotiated.version, &negotiated.secrets.rx)?;
    enable(negotiated.stream.as_raw_fd(), &tx, &rx)?;
    Ok(KtlsStream {
        stream: negotiated.stream,
        closing: Closing::Open,
        reading: Reading::Open,
        cipher: tx.cipher(),
        budget: RecordBudget::new(tx.cipher(), aes_gcm_records),
        linger,
        exhausted: None,
        unreadable: None,
        retire,
    })
}

fn sent_records(descriptor: RawFd, cipher: Cipher) -> io::Result<u64> {
    let mut current = CryptoInfo::probe(cipher);
    let bytes = current.as_mut_bytes();
    let mut len = bytes.len() as libc::socklen_t;
    // SAFETY: the descriptor is open and the buffer is live and as long as the stated length
    let result = unsafe {
        libc::getsockopt(
            descriptor,
            libc::SOL_TLS,
            libc::TLS_TX,
            bytes.as_mut_ptr().cast(),
            &mut len,
        )
    };
    match result {
        0 => Ok(current.sequence()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn enable(descriptor: RawFd, tx: &CryptoInfo, rx: &CryptoInfo) -> io::Result<()> {
    set_option(descriptor, libc::SOL_TCP, libc::TCP_ULP, ULP, "TCP_ULP tls")?;
    set_option(
        descriptor,
        libc::SOL_TLS,
        libc::TLS_TX,
        tx.as_bytes(),
        "TLS_TX",
    )?;
    set_option(
        descriptor,
        libc::SOL_TLS,
        libc::TLS_RX,
        rx.as_bytes(),
        "TLS_RX",
    )
}

fn set_option(
    descriptor: RawFd,
    level: libc::c_int,
    name: libc::c_int,
    value: &[u8],
    option: &str,
) -> io::Result<()> {
    // SAFETY: the descriptor is open for the call and the value is a live buffer of the stated length
    let result = unsafe {
        libc::setsockopt(
            descriptor,
            level,
            name,
            value.as_ptr().cast(),
            value.len() as libc::socklen_t,
        )
    };
    match result {
        0 => Ok(()),
        _ => {
            let error = io::Error::last_os_error();
            Err(io::Error::new(error.kind(), format!("{option}: {error}")))
        }
    }
}

enum Closing {
    Open,
    Notified,
}

enum Reading {
    Open,
    KeyExpired,
}

pub struct KtlsStream {
    stream: TcpStream,
    closing: Closing,
    reading: Reading,
    cipher: Cipher,
    budget: RecordBudget,
    linger: Duration,
    exhausted: Option<Pin<Box<Sleep>>>,
    unreadable: Option<Pin<Box<Sleep>>>,
    retire: Rc<dyn Retire>,
}

#[derive(Debug, PartialEq)]
enum Received {
    Data(usize),
    Empty,
    Closed,
    KeyUpdate,
}

fn empty_message() -> libc::msghdr {
    // SAFETY: msghdr is plain data for which all zero bytes is an empty header
    unsafe { mem::zeroed() }
}

fn receive(descriptor: RawFd, buf: &mut [MaybeUninit<u8>]) -> io::Result<Received> {
    let mut control = [0u64; CONTROL_WORDS];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut message = empty_message();
    message.msg_iov = &mut iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = mem::size_of_val(&control) as _;
    // SAFETY: the iovec and the control buffer outlive the call and the header states their lengths
    let read = unsafe { libc::recvmsg(descriptor, &mut message, 0) };
    let read = usize::try_from(read).map_err(|_| io::Error::last_os_error())?;
    classified(record_type(&message), read, buf)
}

// only a read of no bytes that names no record is the end of the stream: RFC 8446 allows application data records of no bytes
fn classified(kind: Option<u8>, read: usize, buf: &[MaybeUninit<u8>]) -> io::Result<Received> {
    match kind {
        Some(CONTENT_APPLICATION_DATA) if read == 0 => Ok(Received::Empty),
        None | Some(CONTENT_APPLICATION_DATA) => Ok(Received::Data(read)),
        Some(CONTENT_ALERT)
            if read == CLOSE_NOTIFY.len()
                && received_byte(buf, ALERT_DESCRIPTION_AT) == ALERT_CLOSE_NOTIFY =>
        {
            Ok(Received::Closed)
        }
        Some(CONTENT_ALERT) => Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "the peer sent a TLS alert",
        )),
        Some(CONTENT_HANDSHAKE)
            if read > HANDSHAKE_TYPE_AT
                && received_byte(buf, HANDSHAKE_TYPE_AT) == HANDSHAKE_KEY_UPDATE =>
        {
            Ok(Received::KeyUpdate)
        }
        Some(CONTENT_HANDSHAKE) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the peer sent an unexpected post-handshake message",
        )),
        Some(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the peer sent an unexpected TLS record type",
        )),
    }
}

fn hung_up(descriptor: RawFd) -> io::Result<()> {
    let mut polled = libc::pollfd {
        fd: descriptor,
        events: libc::POLLRDHUP,
        revents: 0,
    };
    // SAFETY: the pollfd is live for the call, its count is one, and a zero timeout never blocks
    let ready = unsafe { libc::poll(&mut polled, 1, 0) };
    match ready {
        0 => Err(io::ErrorKind::WouldBlock.into()),
        _ => Ok(()),
    }
}

fn received_byte(message: &[MaybeUninit<u8>], at: usize) -> u8 {
    // SAFETY: called only after recvmsg filled more than `at` bytes
    unsafe { message[at].assume_init() }
}

fn record_type(message: &libc::msghdr) -> Option<u8> {
    // SAFETY: the message header describes the control buffer recvmsg filled
    let header = unsafe { libc::CMSG_FIRSTHDR(message).as_ref() }?;
    let typed = header.cmsg_level == libc::SOL_TLS && header.cmsg_type == libc::TLS_GET_RECORD_TYPE;
    // SAFETY: a TLS_GET_RECORD_TYPE header carries one data byte inside the control buffer
    typed.then(|| unsafe { *libc::CMSG_DATA(header) })
}

fn send_alert(descriptor: RawFd, alert: &[u8]) -> io::Result<()> {
    let mut control = [0u64; CONTROL_WORDS];
    let mut iov = libc::iovec {
        iov_base: alert.as_ptr().cast_mut().cast(),
        iov_len: alert.len(),
    };
    let mut message = empty_message();
    message.msg_iov = &mut iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    // SAFETY: CMSG_SPACE only computes a length
    message.msg_controllen = unsafe { libc::CMSG_SPACE(1) } as _;
    // SAFETY: the control buffer is larger than CMSG_SPACE(1), so the first header and its byte fit in it
    unsafe {
        let header = libc::CMSG_FIRSTHDR(&message);
        (*header).cmsg_level = libc::SOL_TLS;
        (*header).cmsg_type = libc::TLS_SET_RECORD_TYPE;
        (*header).cmsg_len = libc::CMSG_LEN(1) as _;
        *libc::CMSG_DATA(header) = CONTENT_ALERT;
    }
    // SAFETY: the iovec and the control buffer outlive the call; the kernel only reads them
    let sent = unsafe { libc::sendmsg(descriptor, &message, libc::MSG_NOSIGNAL) };
    match sent {
        0.. => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

impl KtlsStream {
    fn poll_within_budget(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.exhausted.is_none() {
            let sent = sent_records(self.stream.as_raw_fd(), self.cipher)?;
            match self.budget.counted(sent) {
                Counted::Within => return Poll::Ready(Ok(())),
                Counted::Retiring => {
                    self.retire.retire();
                    return Poll::Ready(Ok(()));
                }
                Counted::Exhausted => self.exhausted = Some(Box::pin(sleep(self.linger))),
            }
        }
        ready!(self.poll_retire(cx));
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            RECORD_LIMIT_REACHED,
        )))
    }

    fn poll_retire(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Closing::Open = self.closing {
            let _ = ready!(self.poll_close_notify(cx));
            self.closing = Closing::Notified;
            let _ = Pin::new(&mut self.stream).poll_shutdown(cx);
        }
        if let Some(deadline) = &mut self.exhausted
            && deadline.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(());
        }
        self.poll_until_peer_closes(cx)
    }

    // after a KeyUpdate the kernel can decrypt nothing more, so the socket is only watched for the peer's FIN, reset or error
    fn poll_peer_gone(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let descriptor = self.stream.as_raw_fd();
        loop {
            if ready!(self.stream.poll_read_ready(cx)).is_err() {
                return Poll::Ready(());
            }
            match self
                .stream
                .try_io(Interest::READABLE, || hung_up(descriptor))
            {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                _ => return Poll::Ready(()),
            }
        }
    }

    // a read after a KeyUpdate waits for the peer to close no longer than the linger, so a peer that keeps the connection open does not hold it for good
    fn poll_unreadable(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let deadline = self
            .unreadable
            .get_or_insert_with(|| Box::pin(sleep(self.linger)));
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                KEY_UPDATE_OUTLIVED,
            )));
        }
        self.poll_peer_gone(cx).map(Ok)
    }

    fn poll_until_peer_closes(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Reading::KeyExpired = self.reading {
            return self.poll_peer_gone(cx);
        }
        let descriptor = self.stream.as_raw_fd();
        let mut scratch = [MaybeUninit::uninit(); DISCARD_BUFFER_LEN];
        loop {
            if ready!(self.stream.poll_read_ready(cx)).is_err() {
                return Poll::Ready(());
            }
            match self
                .stream
                .try_io(Interest::READABLE, || receive(descriptor, &mut scratch))
            {
                Ok(Received::Data(1..) | Received::Empty) => {}
                Ok(Received::KeyUpdate) => {
                    self.reading = Reading::KeyExpired;
                    return self.poll_peer_gone(cx);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                _ => return Poll::Ready(()),
            }
        }
    }

    fn poll_counted_write(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if self.budget.needs_count() {
            ready!(self.poll_within_budget(cx))?;
        }
        let written = ready!(Pin::new(&mut self.stream).poll_write_vectored(cx, bufs))?;
        self.budget.wrote(written, bufs.len());
        Poll::Ready(Ok(written))
    }

    fn poll_close_notify(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let descriptor = self.stream.as_raw_fd();
        loop {
            ready!(self.stream.poll_write_ready(cx))?;
            match self
                .stream
                .try_io(Interest::WRITABLE, || send_alert(descriptor, &CLOSE_NOTIFY))
            {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                sent => return Poll::Ready(sent),
            }
        }
    }
}

impl AsRawFd for KtlsStream {
    fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl AsyncRead for KtlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Reading::KeyExpired = this.reading {
            return this.poll_unreadable(cx);
        }
        let descriptor = this.stream.as_raw_fd();
        loop {
            ready!(this.stream.poll_read_ready(cx))?;
            // SAFETY: recvmsg only writes initialised bytes into the unfilled part
            let unfilled = unsafe { buf.unfilled_mut() };
            match this
                .stream
                .try_io(Interest::READABLE, || receive(descriptor, unfilled))
            {
                Ok(Received::Data(read)) => {
                    // SAFETY: recvmsg initialised the first `read` bytes of the unfilled part
                    unsafe { buf.assume_init(read) };
                    buf.advance(read);
                    return Poll::Ready(Ok(()));
                }
                Ok(Received::Empty) => {}
                Ok(Received::Closed) => return Poll::Ready(Ok(())),
                Ok(Received::KeyUpdate) => {
                    this.reading = Reading::KeyExpired;
                    this.retire.retire();
                    return this.poll_unreadable(cx);
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

impl AsyncWrite for KtlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_counted_write(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_counted_write(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Closing::Open = this.closing {
            ready!(this.poll_close_notify(cx))?;
            this.closing = Closing::Notified;
        }
        Pin::new(&mut this.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            connection::Connection,
            tls::{
                AES_GCM_RECORDS,
                certified::{Certified, provider},
                fixtures,
                handshake::{Handshake, Secured},
            },
        },
        rustls::{
            ClientConnection, ConnectionTrafficSecrets, ContentType, ProtocolVersion, Stream,
            crypto::{
                cipher::{MessageEncrypter, OutboundChunks, OutboundPlainMessage},
                ring::cipher_suite,
            },
            pki_types::ServerName,
        },
        std::{
            cell::Cell,
            io::Write,
            net::{Shutdown, SocketAddr},
            sync::mpsc::{Receiver, Sender, channel},
            thread::{self, JoinHandle},
            time::Instant,
        },
        tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            time::timeout,
        },
    };

    const BOUND: Duration = Duration::from_secs(5);
    const LINGER: Duration = Duration::from_secs(30);
    const QUIET: Duration = Duration::from_millis(200);
    const PING: &[u8] = b"ping";
    const AFTER: &[u8] = b"after";
    const KEY_UPDATE: [u8; 5] = [HANDSHAKE_KEY_UPDATE, 0, 0, 1, 0];

    #[derive(Default)]
    struct Retirements(Cell<usize>);

    impl Retire for Retirements {
        fn retire(&self) {
            self.0.set(self.0.get() + 1);
        }
    }

    struct Sealing {
        socket: StdTcpStream,
        encrypter: Box<dyn MessageEncrypter>,
        sequence: u64,
    }

    impl Sealing {
        fn send(&mut self, typ: ContentType, payload: &[u8]) {
            let plain = OutboundPlainMessage {
                typ,
                version: ProtocolVersion::TLSv1_2,
                payload: OutboundChunks::Single(payload),
            };
            let record = self.encrypter.encrypt(plain, self.sequence).unwrap();
            self.sequence += 1;
            self.socket.write_all(&record.encode()).unwrap();
        }
    }

    type Script = fn(&mut Sealing);

    fn client(address: SocketAddr, script: Script, closing: Receiver<()>) -> JoinHandle<()> {
        thread::spawn(move || {
            let mut socket = StdTcpStream::connect(address).unwrap();
            let config = fixtures::client_config(&[Cipher::Aes128Gcm], fixtures::ONLY_TLS13);
            let name = ServerName::try_from("localhost").unwrap();
            let mut tls = ClientConnection::new(config, name).unwrap();
            Stream::new(&mut tls, &mut socket).write_all(PING).unwrap();
            let (sequence, secrets) = tls.dangerous_extract_secrets().unwrap().tx;
            let ConnectionTrafficSecrets::Aes128Gcm { key, iv } = secrets else {
                panic!("the client offered only AES-128-GCM");
            };
            let suite = cipher_suite::TLS13_AES_128_GCM_SHA256.tls13().unwrap();
            let mut sealing = Sealing {
                socket,
                encrypter: suite.aead_alg.encrypter(key, iv),
                sequence,
            };
            script(&mut sealing);
            let _ = closing.recv();
            sealing.socket.shutdown(Shutdown::Write).unwrap();
            let _ = io::copy(&mut sealing.socket, &mut io::sink());
        })
    }

    struct Rig {
        served: KtlsStream,
        retirements: Rc<Retirements>,
        close: Sender<()>,
        client: JoinHandle<()>,
    }

    async fn rig(script: Script) -> Option<Rig> {
        rig_lingering(script, LINGER).await
    }

    async fn rig_lingering(script: Script, linger: Duration) -> Option<Rig> {
        let ciphers = probe().ok()?;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (close, closing) = channel();
        let client = client(listener.local_addr().unwrap(), script, closing);
        let (stream, _) = listener.accept().await.unwrap();
        let server = Certified::load(fixtures::files(), provider(&ciphers))
            .unwrap()
            .current();
        let Secured::Kernel(negotiated) = Handshake::new(stream, server, BOUND)
            .unwrap()
            .await
            .unwrap()
        else {
            panic!("a TLS 1.3 connection is handed to the kernel");
        };
        let retirements = Rc::new(Retirements::default());
        let mut served = install(negotiated, AES_GCM_RECORDS, linger, retirements.clone()).unwrap();
        let mut ping = [0; PING.len()];
        served.read_exact(&mut ping).await.unwrap();
        assert_eq!(ping, PING);
        Some(Rig {
            served,
            retirements,
            close,
            client,
        })
    }

    async fn joined(client: JoinHandle<()>) {
        tokio::task::spawn_blocking(move || client.join().unwrap())
            .await
            .unwrap();
    }

    fn an_empty_record_then_bytes(sealing: &mut Sealing) {
        sealing.send(ContentType::ApplicationData, &[]);
        thread::sleep(QUIET);
        sealing.send(ContentType::ApplicationData, AFTER);
    }

    fn a_key_update_then_bytes(sealing: &mut Sealing) {
        sealing.send(ContentType::Handshake, &KEY_UPDATE);
        sealing.send(ContentType::ApplicationData, AFTER);
    }

    #[test]
    fn a_read_of_no_bytes_is_the_end_only_when_it_names_no_record() {
        let empty = |kind| classified(kind, 0, &[]).unwrap();

        assert_eq!(empty(Some(CONTENT_APPLICATION_DATA)), Received::Empty);
        assert_eq!(empty(None), Received::Data(0));
        assert_eq!(
            classified(Some(CONTENT_APPLICATION_DATA), 3, &[]).unwrap(),
            Received::Data(3)
        );
        assert!(classified(Some(CONTENT_HANDSHAKE), 0, &[]).is_err());
        assert!(classified(Some(CONTENT_ALERT), 0, &[]).is_err());
    }

    #[tokio::test]
    async fn an_empty_application_data_record_is_not_the_end_and_the_bytes_after_it_are_read() {
        let Some(mut rig) = rig(an_empty_record_then_bytes).await else {
            return;
        };
        let mut after = [0; AFTER.len()];

        let read = timeout(BOUND, rig.served.read_exact(&mut after)).await;

        read.expect("the bytes never arrived").unwrap();
        assert_eq!(after, AFTER);
        drop(rig.close);
        let mut rest = Vec::new();
        rig.served.read_to_end(&mut rest).await.unwrap();
        assert!(rest.is_empty());
        rig.served.shutdown().await.unwrap();
        joined(rig.client).await;
    }

    #[tokio::test]
    async fn after_a_key_update_a_read_retires_the_connection_once_and_ends_when_the_peer_closes() {
        let Some(mut rig) = rig(a_key_update_then_bytes).await else {
            return;
        };
        let mut unread = [0; AFTER.len()];

        let open = timeout(QUIET, rig.served.read(&mut unread)).await;
        assert!(open.is_err(), "{open:?}");
        assert_eq!(rig.retirements.0.get(), 1);
        drop(rig.close);
        let closed = timeout(BOUND, rig.served.read(&mut unread)).await;

        assert_eq!(closed.expect("the read was never woken").unwrap(), 0);
        assert_eq!(rig.retirements.0.get(), 1);
        rig.served.shutdown().await.unwrap();
        joined(rig.client).await;
    }

    #[tokio::test]
    async fn after_a_key_update_a_read_ends_with_an_error_at_the_linger_when_the_peer_never_closes()
    {
        let Some(mut rig) = rig_lingering(a_key_update_then_bytes, QUIET).await else {
            return;
        };
        let mut unread = [0; AFTER.len()];

        let lingered = timeout(BOUND, rig.served.read(&mut unread)).await;

        let refused = lingered.expect("the read outlived the linger").unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::ConnectionAborted);
        assert_eq!(rig.retirements.0.get(), 1);
        drop(rig.close);
        rig.served.shutdown().await.unwrap();
        joined(rig.client).await;
    }

    #[tokio::test]
    async fn a_connection_shut_down_after_a_key_update_is_released_when_the_peer_closes() {
        let Some(mut rig) = rig(a_key_update_then_bytes).await else {
            return;
        };
        let mut unread = [0; AFTER.len()];
        assert!(timeout(QUIET, rig.served.read(&mut unread)).await.is_err());
        let mut connection = Connection::new(rig.served, LINGER);
        let started = Instant::now();

        let lingering = connection.shutdown();
        tokio::pin!(lingering);
        assert!(timeout(QUIET, &mut lingering).await.is_err());
        drop(rig.close);
        let released = timeout(BOUND, lingering).await;

        released.expect("the linger ran to its bound").unwrap();
        assert!(started.elapsed() < LINGER);
        joined(rig.client).await;
    }
}
