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
    retire: Rc<dyn Retire>,
}

enum Received {
    Data(usize),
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
    match record_type(&message) {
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

    fn poll_until_peer_closes(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Reading::KeyExpired = self.reading {
            return Poll::Pending;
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
                Ok(Received::Data(read)) if read > 0 => {}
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
            return Poll::Pending;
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
                Ok(Received::Closed) => return Poll::Ready(Ok(())),
                Ok(Received::KeyUpdate) => {
                    this.reading = Reading::KeyExpired;
                    this.retire.retire();
                    return Poll::Pending;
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
