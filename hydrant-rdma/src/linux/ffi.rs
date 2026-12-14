use std::{
    ffi::{CStr, c_char, c_int, c_void},
    fmt::Display,
    io,
    mem::{self, align_of, offset_of, size_of},
    ops::RangeInclusive,
    ptr,
    sync::OnceLock,
};

pub(super) const ACCESS_NONE: c_int = 0;
pub(super) const ACCESS_LOCAL_WRITE: c_int = 1;
pub(super) const ACCESS_REMOTE_WRITE: c_int = 1 << 1;
pub(super) const ACCESS_REMOTE_READ: c_int = 1 << 2;

pub(super) const QPT_RC: u32 = 2;
pub(super) const QPS_INIT: u32 = 1;
pub(super) const QPS_RTR: u32 = 2;
pub(super) const QPS_RTS: u32 = 3;
pub(super) const QPS_ERR: u32 = 6;
pub(super) const MTUS: RangeInclusive<u32> = 1..=5;
pub(super) const WR_RDMA_WRITE: u32 = 0;
pub(super) const WR_RDMA_READ: u32 = 4;
pub(super) const SEND_SIGNALED: u32 = 1 << 1;
pub(super) const SEND_INLINE: u32 = 1 << 3;
pub(super) const WC_SUCCESS: u32 = 0;

pub(super) const QP_STATE: c_int = 1;
pub(super) const QP_ACCESS_FLAGS: c_int = 1 << 3;
pub(super) const QP_PKEY_INDEX: c_int = 1 << 4;
pub(super) const QP_PORT: c_int = 1 << 5;
pub(super) const QP_AV: c_int = 1 << 7;
pub(super) const QP_PATH_MTU: c_int = 1 << 8;
pub(super) const QP_TIMEOUT: c_int = 1 << 9;
pub(super) const QP_RETRY_CNT: c_int = 1 << 10;
pub(super) const QP_RNR_RETRY: c_int = 1 << 11;
pub(super) const QP_RQ_PSN: c_int = 1 << 12;
pub(super) const QP_MAX_QP_RD_ATOMIC: c_int = 1 << 13;
pub(super) const QP_MIN_RNR_TIMER: c_int = 1 << 15;
pub(super) const QP_SQ_PSN: c_int = 1 << 16;
pub(super) const QP_MAX_DEST_RD_ATOMIC: c_int = 1 << 17;
pub(super) const QP_DEST_QPN: c_int = 1 << 20;

const OPS_BEFORE_POLL_CQ: usize = 11;
const OPS_BEFORE_POST_SEND: usize = 13;
const OPS_AFTER_POST_SEND: usize = 6;
const ONE_SCATTER: c_int = 1;
const PORT_ATTR_ROOM: usize = 10;

pub(super) type PollCq = unsafe extern "C" fn(*mut IbvCq, c_int, *mut IbvWc) -> c_int;
pub(super) type PostSend =
    unsafe extern "C" fn(*mut IbvQp, *mut IbvSendWr, *mut *mut IbvSendWr) -> c_int;

#[repr(C)]
pub(super) struct IbvDevice {
    _opaque: [u8; 0],
}

#[repr(C)]
pub(super) struct IbvPd {
    _opaque: [u8; 0],
}

#[repr(C)]
pub(super) struct IbvContextOps {
    _before_poll_cq: [*const c_void; OPS_BEFORE_POLL_CQ],
    pub(super) poll_cq: Option<PollCq>,
    _before_post_send: [*const c_void; OPS_BEFORE_POST_SEND],
    pub(super) post_send: Option<PostSend>,
    _after_post_send: [*const c_void; OPS_AFTER_POST_SEND],
}

#[repr(C)]
pub(super) struct IbvContext {
    _device: *mut IbvDevice,
    pub(super) ops: IbvContextOps,
}

#[repr(C)]
pub(super) struct IbvCq {
    pub(super) context: *mut IbvContext,
    _channel: *mut c_void,
    _cq_context: *mut c_void,
    _handle: u32,
    pub(super) cqe: c_int,
}

#[repr(C)]
pub(super) struct IbvQp {
    pub(super) context: *mut IbvContext,
    _qp_context: *mut c_void,
    _pd: *mut IbvPd,
    _send_cq: *mut IbvCq,
    _recv_cq: *mut IbvCq,
    _srq: *mut c_void,
    _handle: u32,
    pub(super) qp_num: u32,
}

#[repr(C)]
pub(super) struct IbvMr {
    _context: *mut IbvContext,
    _pd: *mut IbvPd,
    _addr: *mut c_void,
    _length: usize,
    _handle: u32,
    pub(super) lkey: u32,
    pub(super) rkey: u32,
}

#[repr(C)]
pub(super) struct IbvSge {
    pub(super) addr: u64,
    pub(super) length: u32,
    pub(super) lkey: u32,
}

#[repr(C)]
pub(super) struct IbvRdma {
    pub(super) remote_addr: u64,
    pub(super) rkey: u32,
    _rest_of_union: [u32; 5],
}

impl IbvRdma {
    pub(super) fn new(remote_addr: u64, rkey: u32) -> Self {
        Self {
            remote_addr,
            rkey,
            _rest_of_union: [0; 5],
        }
    }
}

#[repr(C)]
pub(super) struct IbvSendWr {
    wr_id: u64,
    _next: *mut IbvSendWr,
    sg_list: *mut IbvSge,
    num_sge: c_int,
    opcode: u32,
    send_flags: u32,
    _imm_data: u32,
    rdma: IbvRdma,
    _qp_type: u32,
    _bind_mw: [u64; 6],
}

impl IbvSendWr {
    pub(super) fn signalled(wr_id: u64, opcode: u32, sge: &mut IbvSge, rdma: IbvRdma) -> Self {
        Self::flagged(wr_id, opcode, sge, rdma, SEND_SIGNALED)
    }

    pub(super) fn inline(wr_id: u64, opcode: u32, sge: &mut IbvSge, rdma: IbvRdma) -> Self {
        Self::flagged(wr_id, opcode, sge, rdma, SEND_SIGNALED | SEND_INLINE)
    }

    fn flagged(wr_id: u64, opcode: u32, sge: &mut IbvSge, rdma: IbvRdma, send_flags: u32) -> Self {
        Self {
            wr_id,
            _next: ptr::null_mut(),
            sg_list: sge,
            num_sge: ONE_SCATTER,
            opcode,
            send_flags,
            _imm_data: 0,
            rdma,
            _qp_type: 0,
            _bind_mw: [0; 6],
        }
    }
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub(super) struct IbvWc {
    pub(super) wr_id: u64,
    pub(super) status: u32,
    _rest: [u32; 9],
}

#[repr(C)]
#[derive(Default)]
pub(super) struct IbvPortAttr {
    _state: u32,
    _max_mtu: u32,
    pub(super) active_mtu: u32,
    _gid_tbl_len: c_int,
    _port_cap_flags: u32,
    pub(super) max_msg_sz: u32,
    _room: [u32; PORT_ATTR_ROOM],
}

#[repr(C)]
#[derive(Default)]
pub(super) struct IbvQpCap {
    pub(super) max_send_wr: u32,
    pub(super) max_recv_wr: u32,
    pub(super) max_send_sge: u32,
    pub(super) max_recv_sge: u32,
    pub(super) max_inline_data: u32,
}

#[repr(C)]
pub(super) struct IbvQpInitAttr {
    pub(super) qp_context: *mut c_void,
    pub(super) send_cq: *mut IbvCq,
    pub(super) recv_cq: *mut IbvCq,
    pub(super) srq: *mut c_void,
    pub(super) cap: IbvQpCap,
    pub(super) qp_type: u32,
    pub(super) sq_sig_all: c_int,
}

#[repr(C)]
#[derive(Default, Clone, Copy)]
pub(super) struct IbvGid {
    pub(super) raw: [u8; 16],
    _align: [u64; 0],
}

impl From<[u8; 16]> for IbvGid {
    fn from(raw: [u8; 16]) -> Self {
        Self { raw, _align: [] }
    }
}

#[repr(C)]
#[derive(Default)]
pub(super) struct IbvGlobalRoute {
    pub(super) dgid: IbvGid,
    pub(super) flow_label: u32,
    pub(super) sgid_index: u8,
    pub(super) hop_limit: u8,
    pub(super) traffic_class: u8,
}

#[repr(C)]
#[derive(Default)]
pub(super) struct IbvAhAttr {
    pub(super) grh: IbvGlobalRoute,
    pub(super) dlid: u16,
    pub(super) sl: u8,
    pub(super) src_path_bits: u8,
    pub(super) static_rate: u8,
    pub(super) is_global: u8,
    pub(super) port_num: u8,
}

#[repr(C)]
#[derive(Default)]
pub(super) struct IbvQpAttr {
    pub(super) qp_state: u32,
    pub(super) cur_qp_state: u32,
    pub(super) path_mtu: u32,
    pub(super) path_mig_state: u32,
    pub(super) qkey: u32,
    pub(super) rq_psn: u32,
    pub(super) sq_psn: u32,
    pub(super) dest_qp_num: u32,
    pub(super) qp_access_flags: u32,
    pub(super) cap: IbvQpCap,
    pub(super) ah_attr: IbvAhAttr,
    pub(super) alt_ah_attr: IbvAhAttr,
    pub(super) pkey_index: u16,
    pub(super) alt_pkey_index: u16,
    pub(super) en_sqd_async_notify: u8,
    pub(super) sq_draining: u8,
    pub(super) max_rd_atomic: u8,
    pub(super) max_dest_rd_atomic: u8,
    pub(super) min_rnr_timer: u8,
    pub(super) port_num: u8,
    pub(super) timeout: u8,
    pub(super) retry_cnt: u8,
    pub(super) rnr_retry: u8,
    pub(super) alt_port_num: u8,
    pub(super) alt_timeout: u8,
    pub(super) rate_limit: u32,
}

const _: () = {
    assert!(size_of::<IbvContextOps>() == 256);
    assert!(offset_of!(IbvContextOps, poll_cq) == 88);
    assert!(offset_of!(IbvContextOps, post_send) == 200);
    assert!(offset_of!(IbvContext, ops) == 8);
    assert!(offset_of!(IbvCq, context) == 0);
    assert!(offset_of!(IbvCq, cqe) == 28);
    assert!(offset_of!(IbvQp, context) == 0);
    assert!(offset_of!(IbvQp, qp_num) == 52);
    assert!(size_of::<IbvMr>() == 48);
    assert!(offset_of!(IbvMr, lkey) == 36);
    assert!(offset_of!(IbvMr, rkey) == 40);
    assert!(size_of::<IbvSge>() == 16);
    assert!(offset_of!(IbvSge, length) == 8);
    assert!(offset_of!(IbvSge, lkey) == 12);
    assert!(size_of::<IbvSendWr>() == 128 && align_of::<IbvSendWr>() == 8);
    assert!(offset_of!(IbvSendWr, sg_list) == 16);
    assert!(offset_of!(IbvSendWr, num_sge) == 24);
    assert!(offset_of!(IbvSendWr, opcode) == 28);
    assert!(offset_of!(IbvSendWr, send_flags) == 32);
    assert!(offset_of!(IbvSendWr, rdma) + offset_of!(IbvRdma, remote_addr) == 40);
    assert!(offset_of!(IbvSendWr, rdma) + offset_of!(IbvRdma, rkey) == 48);
    assert!(offset_of!(IbvSendWr, wr_id) == 0);
    assert!(size_of::<IbvWc>() == 48);
    assert!(offset_of!(IbvWc, wr_id) == 0);
    assert!(offset_of!(IbvWc, status) == 8);
    assert!(offset_of!(IbvPortAttr, active_mtu) == 8);
    assert!(offset_of!(IbvPortAttr, max_msg_sz) == 20);
    assert!(size_of::<IbvPortAttr>() >= 56);
    assert!(size_of::<IbvQpCap>() == 20);
    assert!(offset_of!(IbvQpCap, max_send_wr) == 0);
    assert!(offset_of!(IbvQpCap, max_recv_wr) == 4);
    assert!(offset_of!(IbvQpCap, max_inline_data) == 16);
    assert!(size_of::<IbvQpInitAttr>() == 64);
    assert!(offset_of!(IbvQpInitAttr, send_cq) == 8);
    assert!(offset_of!(IbvQpInitAttr, recv_cq) == 16);
    assert!(offset_of!(IbvQpInitAttr, cap) == 32);
    assert!(offset_of!(IbvQpInitAttr, qp_type) == 52);
    assert!(offset_of!(IbvQpInitAttr, sq_sig_all) == 56);
    assert!(size_of::<IbvGid>() == 16 && align_of::<IbvGid>() == 8);
    assert!(size_of::<IbvGlobalRoute>() == 24);
    assert!(offset_of!(IbvGlobalRoute, sgid_index) == 20);
    assert!(offset_of!(IbvGlobalRoute, hop_limit) == 21);
    assert!(size_of::<IbvAhAttr>() == 32);
    assert!(offset_of!(IbvAhAttr, is_global) == 29);
    assert!(offset_of!(IbvAhAttr, port_num) == 30);
    assert!(size_of::<IbvQpAttr>() == 144 && align_of::<IbvQpAttr>() == 8);
    assert!(offset_of!(IbvQpAttr, path_mtu) == 8);
    assert!(offset_of!(IbvQpAttr, rq_psn) == 20);
    assert!(offset_of!(IbvQpAttr, sq_psn) == 24);
    assert!(offset_of!(IbvQpAttr, dest_qp_num) == 28);
    assert!(offset_of!(IbvQpAttr, qp_access_flags) == 32);
    assert!(offset_of!(IbvQpAttr, ah_attr) == 56);
    assert!(offset_of!(IbvQpAttr, pkey_index) == 120);
    assert!(offset_of!(IbvQpAttr, max_rd_atomic) == 126);
    assert!(offset_of!(IbvQpAttr, max_dest_rd_atomic) == 127);
    assert!(offset_of!(IbvQpAttr, min_rnr_timer) == 128);
    assert!(offset_of!(IbvQpAttr, port_num) == 129);
    assert!(offset_of!(IbvQpAttr, timeout) == 130);
    assert!(offset_of!(IbvQpAttr, retry_cnt) == 131);
    assert!(offset_of!(IbvQpAttr, rnr_retry) == 132);
    assert!(offset_of!(IbvQpAttr, rate_limit) == 136);
};

/// The library the verbs below come from. It is opened at run time, when an exporter binds or a device list is first taken, so a binary that holds the crate starts without it.
const LIBRARY: &CStr = c"libibverbs.so.1";

static VERBS: OnceLock<Result<Verbs, String>> = OnceLock::new();

/// Opens libibverbs and resolves every verb below, once a process, and says on every call whether that worked. `Binding::bind` and `Devices::list` call it; every verb but the device list takes a handle that comes from a device list, so none runs before it succeeded.
pub(super) fn load() -> io::Result<()> {
    match VERBS.get_or_init(|| Verbs::open(LIBRARY)) {
        Ok(_) => Ok(()),
        Err(missing) => Err(io::Error::new(io::ErrorKind::NotFound, missing.clone())),
    }
}

fn verbs() -> &'static Verbs {
    match VERBS.get() {
        Some(Ok(verbs)) => verbs,
        _ => unreachable!("a verb runs only on a handle from a device list, taken after `load`"),
    }
}

/// The text of the last `dlopen` or `dlsym` failure on this thread, which it also clears.
fn dl_error() -> Option<String> {
    // SAFETY: `dlerror` takes no arguments and only reads the loader's state for this thread
    let error = unsafe { libc::dlerror() };
    if error.is_null() {
        return None;
    }
    // SAFETY: a non-null result is a NUL-terminated string the loader keeps until its next call on this thread, and it is copied at once
    let error = unsafe { CStr::from_ptr(error) };
    Some(error.to_string_lossy().into_owned())
}

fn needed(detail: impl Display) -> String {
    format!(
        "RDMA needs {} (package libibverbs1 / rdma-core): {detail}",
        LIBRARY.to_string_lossy()
    )
}

/// Declares the verbs taken from the library: a table of their pointers, resolved together when it opens, and a function of each name that calls through its pointer.
macro_rules! verbs {
    ($(fn $name:ident($($arg:ident: $ty:ty),* $(,)?) $(-> $ret:ty)?;)*) => {
        struct Verbs {
            $($name: unsafe extern "C" fn($($ty),*) $(-> $ret)?,)*
        }

        impl Verbs {
            /// Opens the library and resolves every verb, or says what is missing.
            fn open(library: &CStr) -> Result<Self, String> {
                // SAFETY: the name is NUL-terminated; the handle is never closed, so the verbs stay loaded for the life of the process
                let handle =
                    unsafe { libc::dlopen(library.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
                if handle.is_null() {
                    return Err(needed(dl_error().unwrap_or_else(|| {
                        format!("cannot open {}", library.to_string_lossy())
                    })));
                }
                Ok(Self {
                    $($name: {
                        let name = concat!(stringify!($name), "\0");
                        dl_error();
                        // SAFETY: the handle is open and the name is NUL-terminated
                        let symbol = unsafe { libc::dlsym(handle, name.as_ptr().cast()) };
                        if symbol.is_null() {
                            return Err(needed(dl_error().unwrap_or_else(|| {
                                format!("no symbol {}", stringify!($name))
                            })));
                        }
                        // SAFETY: the symbol is the libibverbs function of this name, whose C signature the field states
                        unsafe {
                            mem::transmute::<*mut c_void, unsafe extern "C" fn($($ty),*) $(-> $ret)?>(
                                symbol,
                            )
                        }
                    },)*
                })
            }
        }

        $(
            pub(super) unsafe fn $name($($arg: $ty),*) $(-> $ret)? {
                // SAFETY: the caller keeps the contract of the libibverbs function the pointer was resolved to
                unsafe { (verbs().$name)($($arg),*) }
            }
        )*
    };
}

verbs! {
    fn ibv_get_device_list(num_devices: *mut c_int) -> *mut *mut IbvDevice;
    fn ibv_free_device_list(list: *mut *mut IbvDevice);
    fn ibv_get_device_name(device: *mut IbvDevice) -> *const c_char;
    fn ibv_open_device(device: *mut IbvDevice) -> *mut IbvContext;
    fn ibv_close_device(context: *mut IbvContext) -> c_int;
    fn ibv_query_port(context: *mut IbvContext, port_num: u8, port_attr: *mut IbvPortAttr) -> c_int;
    fn ibv_alloc_pd(context: *mut IbvContext) -> *mut IbvPd;
    fn ibv_dealloc_pd(pd: *mut IbvPd) -> c_int;
    fn ibv_reg_mr(pd: *mut IbvPd, addr: *mut c_void, length: usize, access: c_int) -> *mut IbvMr;
    fn ibv_dereg_mr(mr: *mut IbvMr) -> c_int;
    fn ibv_create_cq(
        context: *mut IbvContext,
        cqe: c_int,
        cq_context: *mut c_void,
        channel: *mut c_void,
        comp_vector: c_int,
    ) -> *mut IbvCq;
    fn ibv_destroy_cq(cq: *mut IbvCq) -> c_int;
    fn ibv_create_qp(pd: *mut IbvPd, attr: *mut IbvQpInitAttr) -> *mut IbvQp;
    fn ibv_modify_qp(qp: *mut IbvQp, attr: *mut IbvQpAttr, mask: c_int) -> c_int;
    fn ibv_destroy_qp(qp: *mut IbvQp) -> c_int;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "miri cannot load a shared library")]
    fn a_library_that_is_not_there_is_named_with_its_package_and_the_loader_error() {
        let Err(missing) = Verbs::open(c"libhydrant-no-such-verbs.so.1") else {
            panic!("a library that is not there was opened");
        };
        assert!(
            missing.starts_with("RDMA needs libibverbs.so.1 (package libibverbs1 / rdma-core): "),
            "{missing}"
        );
        assert!(
            missing.contains("libhydrant-no-such-verbs.so.1"),
            "{missing}"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "miri cannot load a shared library")]
    fn a_library_without_the_verbs_is_refused_with_the_first_symbol_it_lacks() {
        let Err(missing) = Verbs::open(c"libc.so.6") else {
            panic!("libc was taken for libibverbs");
        };
        assert!(
            missing.starts_with("RDMA needs libibverbs.so.1"),
            "{missing}"
        );
        assert!(missing.contains("ibv_get_device_list"), "{missing}");
    }
}
