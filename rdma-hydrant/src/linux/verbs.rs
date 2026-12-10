use {
    super::{
        ffi::{self, IbvContext, IbvCq, IbvDevice, IbvMr, IbvPd, IbvQp},
        handshake::Endpoint,
        port::Port,
    },
    crate::landing::random_word,
    std::{
        ffi::{CStr, c_int},
        io,
        ops::{Deref, DerefMut, RangeInclusive},
        ptr::{self, NonNull},
        slice,
        sync::Arc,
        time::Duration,
    },
};

pub(super) const SEND_DEPTH: u32 = 8;
const COMPLETION_DEPTH: c_int = 2 * SEND_DEPTH as c_int;
const RECEIVE_DEPTH: u32 = 1;
const SCATTER: u32 = 1;
const NO_COMPLETION_VECTOR: c_int = 0;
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

#[derive(Clone, Copy)]
pub(super) enum Access {
    Staging,
    Scratch,
    Control,
    Ring,
}

impl Access {
    fn flags(self) -> c_int {
        match self {
            Self::Staging => ffi::ACCESS_NONE,
            Self::Scratch => ffi::ACCESS_LOCAL_WRITE,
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
        let exponent = ACK_TIMEOUT_EXPONENTS
            .clone()
            .find(|exponent| ACK_TIMEOUT_UNIT * (1 << exponent) >= wanted)
            .unwrap_or(*ACK_TIMEOUT_EXPONENTS.end());
        Self(exponent)
    }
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
    mtu: u32,
    context: Context,
}

// SAFETY: libibverbs objects may be used from any thread, and the domain only hands out its handles to the wrappers below
unsafe impl Send for Domain {}
// SAFETY: as above; the calls made through a shared domain are thread-safe in libibverbs
unsafe impl Sync for Domain {}

impl Domain {
    pub(super) fn open(port: &Port) -> io::Result<Arc<Self>> {
        let context = Context::open(&port.device)?;
        let mtu = context.active_mtu(port.number)?;
        // SAFETY: the context is open for the life of the call
        let pd = unsafe { ffi::ibv_alloc_pd(context.0.as_ptr()) };
        let pd = NonNull::new(pd).ok_or_else(io::Error::last_os_error)?;
        Ok(Arc::new(Self { pd, mtu, context }))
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
            _domain: Arc::clone(self),
        })
    }

    fn completions(self: &Arc<Self>) -> io::Result<Completions> {
        // SAFETY: the context is open for the life of `self`, and no channel or user context is attached
        let cq = unsafe {
            ffi::ibv_create_cq(
                self.context.0.as_ptr(),
                COMPLETION_DEPTH,
                ptr::null_mut(),
                ptr::null_mut(),
                NO_COMPLETION_VECTOR,
            )
        };
        Ok(Completions {
            cq: NonNull::new(cq).ok_or_else(io::Error::last_os_error)?,
            _domain: Arc::clone(self),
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

    fn active_mtu(&self, port: u8) -> io::Result<u32> {
        let mut attributes = ffi::IbvPortAttr::default();
        // SAFETY: the context is open, and the attributes have room for every field the library writes
        match unsafe { ffi::ibv_query_port(self.0.as_ptr(), port, &mut attributes) } {
            0 if ffi::MTUS.contains(&attributes.active_mtu) => Ok(attributes.active_mtu),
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
    _domain: Arc<Domain>,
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
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: the region was registered once, and the queue pair that sent from or into it was destroyed before
        unsafe { ffi::ibv_dereg_mr(self.mr.as_ptr()) };
    }
}

pub(super) struct Registered {
    region: Region,
    memory: Anonymous,
}

impl Registered {
    pub(super) fn map(domain: &Arc<Domain>, len: usize, access: Access) -> io::Result<Self> {
        let memory = Anonymous::map(len)?;
        Ok(Self {
            region: domain.register(memory.base, memory.len, access)?,
            memory,
        })
    }

    pub(super) fn lkey(&self) -> u32 {
        self.region.lkey()
    }

    pub(super) fn address(&self, offset: usize) -> u64 {
        assert!(offset <= self.memory.len);
        self.memory.base.as_ptr() as u64 + offset as u64
    }

    pub(super) fn base(&self) -> NonNull<u8> {
        self.memory.base
    }
}

impl Deref for Registered {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: the mapping holds `len` initialised bytes for the life of `self`, and the NIC only reads the parts a caller handed it
        unsafe { slice::from_raw_parts(self.memory.base.as_ptr(), self.memory.len) }
    }
}

impl DerefMut for Registered {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as in `deref`, and the caller writes only bytes no posted request still reads
        unsafe { slice::from_raw_parts_mut(self.memory.base.as_ptr(), self.memory.len) }
    }
}

struct Anonymous {
    base: NonNull<u8>,
    len: usize,
}

// SAFETY: the mapping is private memory of this process, unmapped once by its owner
unsafe impl Send for Anonymous {}

impl Anonymous {
    fn map(len: usize) -> io::Result<Self> {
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
        Ok(Self {
            base: NonNull::new(mapped.cast()).ok_or_else(io::Error::last_os_error)?,
            len,
        })
    }
}

impl Drop for Anonymous {
    fn drop(&mut self) {
        // SAFETY: `base` and `len` describe the mapping made in `map`, and its region was deregistered before
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
    }
}

struct Completions {
    cq: NonNull<IbvCq>,
    _domain: Arc<Domain>,
}

// SAFETY: a completion queue is a handle libibverbs lets any thread use, and only the owner of its queue pair polls it
unsafe impl Send for Completions {}

impl Completions {
    fn poll(&self, into: &mut [ffi::IbvWc]) -> io::Result<usize> {
        let cq = self.cq.as_ptr();
        // SAFETY: the queue is alive, and its context's operations table is filled in by the provider
        let poll = unsafe { (*(*cq).context).ops.poll_cq }
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported))?;
        let room = c_int::try_from(into.len()).unwrap_or(c_int::MAX);
        // SAFETY: `into` has room for the `room` entries asked for
        let polled = unsafe { poll(cq, room, into.as_mut_ptr()) };
        usize::try_from(polled).map_err(|_| io::Error::other("the completion queue failed"))
    }
}

impl Drop for Completions {
    fn drop(&mut self) {
        // SAFETY: the queue pair attached to it was destroyed before
        unsafe { ffi::ibv_destroy_cq(self.cq.as_ptr()) };
    }
}

pub(super) struct QueuePair {
    qp: NonNull<IbvQp>,
    psn: u32,
    mtu: u32,
    completions: Completions,
}

// SAFETY: a queue pair is a handle libibverbs lets any thread use; its owner posts and polls from one thread at a time
unsafe impl Send for QueuePair {}

impl QueuePair {
    pub(super) fn create(domain: &Arc<Domain>) -> io::Result<Self> {
        let completions = domain.completions()?;
        let cq = completions.cq.as_ptr();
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
                max_inline_data: 0,
            },
            qp_type: ffi::QPT_RC,
            sq_sig_all: 0,
        };
        // SAFETY: the protection domain and the completion queue are alive, and the attributes are fully initialised
        let qp = unsafe { ffi::ibv_create_qp(domain.pd.as_ptr(), &mut attributes) };
        Ok(Self {
            qp: NonNull::new(qp).ok_or_else(io::Error::last_os_error)?,
            psn: Self::starting_psn(),
            mtu: domain.mtu,
            completions,
        })
    }

    pub(super) fn endpoint(&self, port: &Port) -> Endpoint {
        Endpoint {
            // SAFETY: the queue pair is alive for the life of `self`
            qpn: unsafe { self.qp.as_ref() }.qp_num,
            psn: self.psn,
            gid: port.gid,
            mtu: self.mtu,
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

    pub(super) fn post(&self, transfer: &Transfer) -> io::Result<()> {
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

    pub(super) fn reap(&self, into: &mut [ffi::IbvWc]) -> io::Result<usize> {
        self.completions.poll(into)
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
            path_mtu: self.mtu.min(remote.mtu),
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

    fn starting_psn() -> u32 {
        random_word() as u32 & PSN_MASK
    }

    fn modify(&self, mut attributes: ffi::IbvQpAttr, mask: c_int) -> io::Result<()> {
        // SAFETY: the queue pair is alive and the attributes are fully initialised
        match unsafe { ffi::ibv_modify_qp(self.qp.as_ptr(), &mut attributes, mask) } {
            0 => Ok(()),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }

    fn post_one(&self, request: &mut ffi::IbvSendWr) -> io::Result<()> {
        let qp = self.qp.as_ptr();
        // SAFETY: the queue pair is alive, and its context's operations table is filled in by the provider
        let post = unsafe { (*(*qp).context).ops.post_send }
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported))?;
        let mut bad = ptr::null_mut();
        // SAFETY: the provider copies the single request and its scatter entry during the call, and the caller keeps the memory they name registered until the completion is reaped
        match unsafe { post(qp, request, &mut bad) } {
            0 => Ok(()),
            error => Err(io::Error::from_raw_os_error(error)),
        }
    }
}

impl Drop for QueuePair {
    fn drop(&mut self) {
        // SAFETY: the queue pair was created once; destroying it stops the NIC from touching the memory its requests named
        unsafe { ffi::ibv_destroy_qp(self.qp.as_ptr()) };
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
