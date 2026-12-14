use {
    super::{
        ffi::{self, IbvContext, IbvCq, IbvDevice, IbvMr, IbvPd, IbvQp, IbvWc},
        handshake::Endpoint,
        port::Port,
    },
    crate::landing::{LINE, Posted, random_word},
    std::{
        ffi::{CStr, c_int},
        io,
        ops::{Deref, DerefMut, RangeInclusive},
        ptr::{self, NonNull},
        slice,
        sync::{
            Arc,
            atomic::{AtomicU32, Ordering::Relaxed},
        },
        time::Duration,
    },
};

const SEND_DEPTH: u32 = 8;
const BLOCK_ENTRIES: c_int = 1024;
const RECEIVE_DEPTH: u32 = 1;
const INLINE_BYTES: u32 = LINE as u32;
const SCATTER: u32 = 1;
const NO_COMPLETION_VECTOR: c_int = 0;
const NO_LKEY: u32 = 0;
const DEFAULT_PKEY: u16 = 0;
const GLOBAL: u8 = 1;
const HOP_LIMIT: u8 = 64;
const READS_IN_FLIGHT: u8 = 1;
const MIN_RNR_TIMER: u8 = 12;
const ACK_TIMEOUT_UNIT: Duration = Duration::from_nanos(4096);
const ROUND_TRIPS_PER_ACK_TIMEOUT: u32 = 16;
const ACK_TIMEOUT_EXPONENTS: RangeInclusive<u8> = 10..=14;
const RETRIES: u8 = 7;
const PSN_MASK: u32 = (1 << 24) - 1;
const UNREPORTED: u32 = 0;

#[derive(Clone, Copy)]
pub(super) enum Access {
    Staging,
    Words,
    Control,
    Ring,
}

impl Access {
    fn flags(self) -> c_int {
        match self {
            Self::Staging => ffi::ACCESS_NONE,
            Self::Words => ffi::ACCESS_LOCAL_WRITE,
            Self::Control => ffi::ACCESS_REMOTE_READ,
            Self::Ring => ffi::ACCESS_LOCAL_WRITE | ffi::ACCESS_REMOTE_WRITE,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Admits {
    Nothing,
    WritesAndReads,
}

impl Admits {
    fn flags(self) -> u32 {
        let flags = match self {
            Self::Nothing => ffi::ACCESS_NONE,
            Self::WritesAndReads => ffi::ACCESS_REMOTE_WRITE | ffi::ACCESS_REMOTE_READ,
        };
        flags as u32
    }
}

#[derive(Clone, Copy)]
pub(super) enum Op {
    Write,
    Read,
}

impl Op {
    fn opcode(self) -> u32 {
        match self {
            Self::Write => ffi::WR_RDMA_WRITE,
            Self::Read => ffi::WR_RDMA_READ,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct AckTimeout(u8);

impl AckTimeout {
    pub(super) fn after(round_trip: Duration) -> Self {
        let wanted = round_trip.saturating_mul(ROUND_TRIPS_PER_ACK_TIMEOUT);
        ACK_TIMEOUT_EXPONENTS
            .clone()
            .map(Self)
            .find(|timeout| timeout.span() >= wanted)
            .unwrap_or(Self(*ACK_TIMEOUT_EXPONENTS.end()))
    }

    pub(super) fn span(self) -> Duration {
        ACK_TIMEOUT_UNIT * (1 << self.0)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Link {
    mtu: u32,
    longest_write: u32,
}

pub(super) struct Transfer {
    pub(super) op: Op,
    pub(super) id: u64,
    pub(super) local: u64,
    pub(super) lkey: u32,
    pub(super) remote: u64,
    pub(super) rkey: u32,
    pub(super) len: u32,
}

pub(super) struct Domain {
    pd: NonNull<IbvPd>,
    context: Context,
}

// SAFETY: libibverbs objects may be used from any thread, and the domain only hands out its handles to the wrappers below
unsafe impl Send for Domain {}
// SAFETY: as above; the calls made through a shared domain are thread-safe in libibverbs
unsafe impl Sync for Domain {}

impl Domain {
    pub(super) fn open(device: &str) -> io::Result<Arc<Self>> {
        let context = Context::open(device)?;
        // SAFETY: the context is open for the life of the call
        let pd = unsafe { ffi::ibv_alloc_pd(context.0.as_ptr()) };
        let pd = NonNull::new(pd).ok_or_else(io::Error::last_os_error)?;
        Ok(Arc::new(Self { pd, context }))
    }

    pub(super) fn link(&self, port: u8) -> io::Result<Link> {
        self.context.link(port)
    }

    pub(super) fn register(
        self: &Arc<Self>,
        at: NonNull<u8>,
        len: usize,
        access: Access,
    ) -> io::Result<Region> {
        // SAFETY: the caller keeps `len` bytes at `at` mapped for as long as the region lives
        let mr =
            unsafe { ffi::ibv_reg_mr(self.pd.as_ptr(), at.as_ptr().cast(), len, access.flags()) };
        Ok(Region {
            mr: NonNull::new(mr).ok_or_else(io::Error::last_os_error)?,
            domain: Arc::clone(self),
        })
    }
}

impl Drop for Domain {
    fn drop(&mut self) {
        // SAFETY: every region, completion queue and queue pair holds the domain, so none outlives the protection domain
        unsafe { ffi::ibv_dealloc_pd(self.pd.as_ptr()) };
    }
}

struct Context(NonNull<IbvContext>);

impl Context {
    fn open(name: &str) -> io::Result<Self> {
        let devices = Devices::list()?;
        let device = devices.named(name).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("no RDMA device {name}"))
        })?;
        // SAFETY: the device comes from a list that is still alive
        let context = unsafe { ffi::ibv_open_device(device.as_ptr()) };
        NonNull::new(context)
            .map(Self)
            .ok_or_else(io::Error::last_os_error)
    }

    fn link(&self, port: u8) -> io::Result<Link> {
        let mut attributes = ffi::IbvPortAttr::default();
        // SAFETY: the context is open, and the attributes have room for every field the library writes
        match unsafe { ffi::ibv_query_port(self.0.as_ptr(), port, &mut attributes) } {
            0 if ffi::MTUS.contains(&attributes.active_mtu) => Ok(Link {
                mtu: attributes.active_mtu,
                longest_write: match attributes.max_msg_sz {
                    UNREPORTED => u32::MAX,
                    longest => longest,
                },
            }),
            0 => Err(io::Error::other("the port reports no active MTU")),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        // SAFETY: the protection domain opened on this context was deallocated before
        unsafe { ffi::ibv_close_device(self.0.as_ptr()) };
    }
}

struct Devices {
    list: NonNull<*mut IbvDevice>,
    len: usize,
}

impl Devices {
    fn list() -> io::Result<Self> {
        ffi::load()?;
        let mut len: c_int = 0;
        // SAFETY: `len` is a valid out-pointer
        let list = unsafe { ffi::ibv_get_device_list(&mut len) };
        Ok(Self {
            list: NonNull::new(list).ok_or_else(io::Error::last_os_error)?,
            len: usize::try_from(len).unwrap_or(0),
        })
    }

    fn named(&self, name: &str) -> Option<NonNull<IbvDevice>> {
        // SAFETY: the list holds `len` device pointers until it is freed in drop
        let devices = unsafe { slice::from_raw_parts(self.list.as_ptr(), self.len) };
        devices
            .iter()
            .filter_map(|device| NonNull::new(*device))
            .find(|device| Self::name_of(*device) == Some(name))
    }

    fn name_of<'d>(device: NonNull<IbvDevice>) -> Option<&'d str> {
        // SAFETY: the device is alive while its list is
        let name = unsafe { ffi::ibv_get_device_name(device.as_ptr()) };
        // SAFETY: a non-null name is a NUL-terminated string owned by the device
        (!name.is_null()).then(|| unsafe { CStr::from_ptr(name) }.to_str().ok())?
    }
}

impl Drop for Devices {
    fn drop(&mut self) {
        // SAFETY: the list came from `ibv_get_device_list` and is freed once
        unsafe { ffi::ibv_free_device_list(self.list.as_ptr()) };
    }
}

pub(super) struct Region {
    mr: NonNull<IbvMr>,
    domain: Arc<Domain>,
}

// SAFETY: a memory region is a handle libibverbs lets any thread use or deregister
unsafe impl Send for Region {}

impl Region {
    pub(super) fn lkey(&self) -> u32 {
        // SAFETY: the region is registered for the life of `self`
        unsafe { self.mr.as_ref() }.lkey
    }

    pub(super) fn rkey(&self) -> u32 {
        // SAFETY: as above
        unsafe { self.mr.as_ref() }.rkey
    }

    pub(super) fn domain(&self) -> &Arc<Domain> {
        &self.domain
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: the region was registered once; a queue pair still alive that names it only gets an access error once it is gone
        unsafe { ffi::ibv_dereg_mr(self.mr.as_ptr()) };
    }
}

pub(super) struct Mapped {
    base: NonNull<u8>,
    len: usize,
}

// SAFETY: the mapping is private memory of this process, unmapped once by its owner
unsafe impl Send for Mapped {}

impl Mapped {
    pub(super) fn map(len: usize) -> io::Result<Self> {
        // SAFETY: a fresh private anonymous mapping that aliases nothing
        let mapped = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let mapped = Self {
            base: NonNull::new(mapped.cast()).ok_or_else(io::Error::last_os_error)?,
            len,
        };
        // SAFETY: the range is the whole mapping just made
        match unsafe { libc::madvise(mapped.base.as_ptr().cast(), len, libc::MADV_DONTFORK) } {
            0 => Ok(mapped),
            _ => Err(io::Error::last_os_error()),
        }
    }

    pub(super) fn register(&self, domain: &Arc<Domain>, access: Access) -> io::Result<Region> {
        domain.register(self.base, self.len, access)
    }

    pub(super) fn address(&self, offset: usize) -> u64 {
        assert!(offset <= self.len);
        self.base.as_ptr() as u64 + offset as u64
    }

    pub(super) fn base(&self) -> NonNull<u8> {
        self.base
    }
}

impl Deref for Mapped {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the mapping holds `len` initialised bytes for the life of `self`, and the NIC only reads the parts a caller handed it
        unsafe { slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }
}

impl DerefMut for Mapped {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as in `deref`, and the caller writes only bytes no posted request still reads
        unsafe { slice::from_raw_parts_mut(self.base.as_ptr(), self.len) }
    }
}

impl Drop for Mapped {
    fn drop(&mut self) {
        // SAFETY: `base` and `len` describe the mapping made in `map`; a region still registered on it keeps its pages pinned until it is deregistered
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
    }
}

pub(super) struct Block {
    cq: NonNull<IbvCq>,
    room: AtomicU32,
    device: usize,
    domain: Arc<Domain>,
}

// SAFETY: a completion queue is a handle libibverbs lets any thread use; one thread polls it while others attach or destroy queue pairs on it
unsafe impl Send for Block {}
// SAFETY: as above, and the room is an atomic
unsafe impl Sync for Block {}

impl Block {
    pub(super) fn open(domain: &Arc<Domain>, device: usize) -> io::Result<Arc<Self>> {
        // SAFETY: the context is open for the life of `domain`, and no channel or user context is attached
        let cq = unsafe {
            ffi::ibv_create_cq(
                domain.context.0.as_ptr(),
                BLOCK_ENTRIES,
                ptr::null_mut(),
                ptr::null_mut(),
                NO_COMPLETION_VECTOR,
            )
        };
        let cq = NonNull::new(cq).ok_or_else(io::Error::last_os_error)?;
        // SAFETY: the queue was just created and its size is filled in
        let entries = u32::try_from(unsafe { cq.as_ref() }.cqe).unwrap_or_default();
        Ok(Arc::new(Self {
            cq,
            room: AtomicU32::new(entries),
            device,
            domain: Arc::clone(domain),
        }))
    }

    pub(super) fn device(&self) -> usize {
        self.device
    }

    pub(super) fn room(&self) -> u32 {
        self.room.load(Relaxed)
    }

    pub(super) fn domain(&self) -> &Arc<Domain> {
        &self.domain
    }

    pub(super) fn poll(&self, into: &mut [IbvWc]) -> io::Result<usize> {
        let cq = self.cq.as_ptr();
        // SAFETY: the queue is alive, and its context's operations table is filled in by the provider
        let poll = unsafe { (*(*cq).context).ops.poll_cq }
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported))?;
        let room = c_int::try_from(into.len()).unwrap_or(c_int::MAX);
        // SAFETY: `into` has room for the `room` entries asked for
        let polled = unsafe { poll(cq, room, into.as_mut_ptr()) };
        usize::try_from(polled).map_err(|_| io::Error::other("the completion queue failed"))
    }

    fn take(&self, entries: u32) -> bool {
        self.room
            .try_update(Relaxed, Relaxed, |room| room.checked_sub(entries))
            .is_ok()
    }

    fn give(&self, entries: u32) {
        self.room.fetch_add(entries, Relaxed);
    }
}

impl Drop for Block {
    fn drop(&mut self) {
        // SAFETY: every queue pair attached to it holds the block, so all were destroyed before
        unsafe { ffi::ibv_destroy_cq(self.cq.as_ptr()) };
    }
}

pub(super) struct QueuePair {
    handle: Handle,
    psn: u32,
    link: Link,
    room: Room,
}

struct Handle(NonNull<IbvQp>);

// SAFETY: a queue pair is a handle libibverbs lets any thread use; its owner posts and polls from one thread at a time
unsafe impl Send for Handle {}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: the queue pair is destroyed once, by its owner; that stops the NIC from touching the memory its requests named
        unsafe { ffi::ibv_destroy_qp(self.0.as_ptr()) };
    }
}

/// The entries a queue pair took in its block, given back when dropped.
pub(super) struct Room {
    block: Arc<Block>,
    entries: u32,
}

impl Room {
    pub(super) fn block(&self) -> &Arc<Block> {
        &self.block
    }
}

impl Drop for Room {
    fn drop(&mut self) {
        self.block.give(self.entries);
    }
}

impl QueuePair {
    pub(super) fn create(block: &Arc<Block>, link: Link) -> io::Result<Option<Self>> {
        let cq = block.cq.as_ptr();
        let mut attributes = ffi::IbvQpInitAttr {
            qp_context: ptr::null_mut(),
            send_cq: cq,
            recv_cq: cq,
            srq: ptr::null_mut(),
            cap: ffi::IbvQpCap {
                max_send_wr: SEND_DEPTH,
                max_recv_wr: RECEIVE_DEPTH,
                max_send_sge: SCATTER,
                max_recv_sge: SCATTER,
                max_inline_data: INLINE_BYTES,
            },
            qp_type: ffi::QPT_RC,
            sq_sig_all: 0,
        };
        // SAFETY: the protection domain and the completion queue are alive, and the attributes are fully initialised
        let qp = unsafe { ffi::ibv_create_qp(block.domain.pd.as_ptr(), &mut attributes) };
        let handle = Handle(NonNull::new(qp).ok_or_else(io::Error::last_os_error)?);
        let cap = &attributes.cap;
        let entries = cap.max_send_wr + cap.max_recv_wr;
        if cap.max_inline_data < INLINE_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the NIC cannot send a line inline",
            ));
        }
        if !block.take(entries) {
            return Ok(None);
        }
        Ok(Some(Self {
            handle,
            psn: Self::starting_psn(),
            link,
            room: Room {
                block: Arc::clone(block),
                entries,
            },
        }))
    }

    pub(super) fn device(&self) -> usize {
        self.room.block.device
    }

    pub(super) fn block(&self) -> &Arc<Block> {
        &self.room.block
    }

    pub(super) fn entries(&self) -> u32 {
        self.room.entries
    }

    pub(super) fn longest_write(&self) -> usize {
        self.link.longest_write as usize
    }

    /// Destroys the queue pair and hands back its room in the block, which may still hold completions of what the pair posted until a poll finds the block empty.
    pub(super) fn retire(self) -> Room {
        let Self { handle, room, .. } = self;
        drop(handle);
        room
    }

    pub(super) fn endpoint(&self, port: &Port) -> Endpoint {
        Endpoint {
            // SAFETY: the queue pair is alive for the life of `self`
            qpn: unsafe { self.handle.0.as_ref() }.qp_num,
            psn: self.psn,
            gid: port.gid,
            mtu: self.link.mtu,
        }
    }

    pub(super) fn connect(
        &self,
        port: &Port,
        remote: &Endpoint,
        admits: Admits,
        timeout: AckTimeout,
    ) -> io::Result<()> {
        self.modify(Self::initialised(port, admits), Self::INIT_MASK)?;
        self.modify(self.ready_to_receive(port, remote), Self::RTR_MASK)?;
        self.modify(self.ready_to_send(timeout), Self::RTS_MASK)
    }

    pub(super) fn post(&self, transfer: &Transfer) -> io::Result<Posted> {
        let mut sge = ffi::IbvSge {
            addr: transfer.local,
            length: transfer.len,
            lkey: transfer.lkey,
        };
        let rdma = ffi::IbvRdma::new(transfer.remote, transfer.rkey);
        let opcode = transfer.op.opcode();
        self.post_one(&mut ffi::IbvSendWr::signalled(
            transfer.id,
            opcode,
            &mut sge,
            rdma,
        ))
    }

    pub(super) fn post_line(
        &self,
        id: u64,
        line: &[u8; LINE],
        remote: u64,
        rkey: u32,
    ) -> io::Result<Posted> {
        let mut sge = ffi::IbvSge {
            addr: line.as_ptr() as u64,
            length: INLINE_BYTES,
            lkey: NO_LKEY,
        };
        let rdma = ffi::IbvRdma::new(remote, rkey);
        self.post_one(&mut ffi::IbvSendWr::inline(
            id,
            ffi::WR_RDMA_WRITE,
            &mut sge,
            rdma,
        ))
    }

    const INIT_MASK: c_int =
        ffi::QP_STATE | ffi::QP_PKEY_INDEX | ffi::QP_PORT | ffi::QP_ACCESS_FLAGS;
    const RTR_MASK: c_int = ffi::QP_STATE
        | ffi::QP_AV
        | ffi::QP_PATH_MTU
        | ffi::QP_DEST_QPN
        | ffi::QP_RQ_PSN
        | ffi::QP_MAX_DEST_RD_ATOMIC
        | ffi::QP_MIN_RNR_TIMER;
    const RTS_MASK: c_int = ffi::QP_STATE
        | ffi::QP_TIMEOUT
        | ffi::QP_RETRY_CNT
        | ffi::QP_RNR_RETRY
        | ffi::QP_SQ_PSN
        | ffi::QP_MAX_QP_RD_ATOMIC;

    fn initialised(port: &Port, admits: Admits) -> ffi::IbvQpAttr {
        ffi::IbvQpAttr {
            qp_state: ffi::QPS_INIT,
            pkey_index: DEFAULT_PKEY,
            port_num: port.number,
            qp_access_flags: admits.flags(),
            ..Default::default()
        }
    }

    fn ready_to_receive(&self, port: &Port, remote: &Endpoint) -> ffi::IbvQpAttr {
        ffi::IbvQpAttr {
            qp_state: ffi::QPS_RTR,
            path_mtu: self.link.mtu.min(remote.mtu),
            dest_qp_num: remote.qpn,
            rq_psn: remote.psn,
            max_dest_rd_atomic: READS_IN_FLIGHT,
            min_rnr_timer: MIN_RNR_TIMER,
            ah_attr: ffi::IbvAhAttr {
                grh: ffi::IbvGlobalRoute {
                    dgid: remote.gid.octets().into(),
                    sgid_index: port.gid_index,
                    hop_limit: HOP_LIMIT,
                    ..Default::default()
                },
                is_global: GLOBAL,
                port_num: port.number,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn ready_to_send(&self, timeout: AckTimeout) -> ffi::IbvQpAttr {
        ffi::IbvQpAttr {
            qp_state: ffi::QPS_RTS,
            timeout: timeout.0,
            retry_cnt: RETRIES,
            rnr_retry: RETRIES,
            sq_psn: self.psn,
            max_rd_atomic: READS_IN_FLIGHT,
            ..Default::default()
        }
    }

    pub(super) fn fail(&self) -> io::Result<()> {
        let failed = ffi::IbvQpAttr {
            qp_state: ffi::QPS_ERR,
            ..Default::default()
        };
        self.modify(failed, ffi::QP_STATE)
    }

    fn starting_psn() -> u32 {
        random_word() as u32 & PSN_MASK
    }

    fn modify(&self, mut attributes: ffi::IbvQpAttr, mask: c_int) -> io::Result<()> {
        // SAFETY: the queue pair is alive and the attributes are fully initialised
        match unsafe { ffi::ibv_modify_qp(self.handle.0.as_ptr(), &mut attributes, mask) } {
            0 => Ok(()),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }

    fn post_one(&self, request: &mut ffi::IbvSendWr) -> io::Result<Posted> {
        let qp = self.handle.0.as_ptr();
        // SAFETY: the queue pair is alive, and its context's operations table is filled in by the provider
        let post = unsafe { (*(*qp).context).ops.post_send }
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported))?;
        let mut bad = ptr::null_mut();
        // SAFETY: the provider copies the single request, its scatter entry and any inline bytes during the call, and the caller keeps registered memory it names until the completion is reaped
        match unsafe { post(qp, request, &mut bad) } {
            0 => Ok(Posted::Sent),
            libc::ENOMEM => Ok(Posted::Full),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOOPBACK: Duration = Duration::from_micros(30);
    const ACROSS_A_RACK: Duration = Duration::from_millis(1);
    const ACROSS_A_CONTINENT: Duration = Duration::from_millis(40);

    #[test]
    fn the_ack_timeout_is_the_smallest_exponent_covering_sixteen_round_trips() {
        assert_eq!(AckTimeout::after(Duration::ZERO), AckTimeout(10));
        assert_eq!(AckTimeout::after(LOOPBACK), AckTimeout(10));
        assert_eq!(AckTimeout::after(ACROSS_A_RACK), AckTimeout(12));
        assert_eq!(AckTimeout::after(ACROSS_A_CONTINENT), AckTimeout(14));
    }
}
