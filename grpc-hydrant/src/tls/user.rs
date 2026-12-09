use {
    super::{
        Retire,
        budget::{Counted, RecordBudget},
        certified::cipher_of,
        crypto_info::Cipher,
        handshake::{Socket, UserSpace, poll_send},
    },
    rustls::ServerConnection,
    std::{
        io::{self, IoSlice, Read, Write},
        os::fd::{AsRawFd, RawFd},
        pin::Pin,
        rc::Rc,
        task::{Context, Poll, ready},
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpStream,
    },
};

pub const BUFFER_LIMIT: usize = 64 << 10;
const RECORD_PLAINTEXT_LEN: usize = 16 << 10;

enum Closing {
    Open,
    Notified,
}

pub struct UserTls {
    stream: TcpStream,
    tls: ServerConnection,
    closing: Closing,
    records: u64,
    budget: RecordBudget,
    retire: Rc<dyn Retire>,
}

impl UserTls {
    pub fn new(user: Box<UserSpace>, aes_gcm_records: u64, retire: Rc<dyn Retire>) -> Self {
        let UserSpace { stream, mut tls } = *user;
        tls.set_buffer_limit(Some(BUFFER_LIMIT));
        let cipher = tls
            .negotiated_cipher_suite()
            .and_then(cipher_of)
            .unwrap_or(Cipher::Aes128Gcm);
        Self {
            stream,
            tls,
            closing: Closing::Open,
            records: 0,
            budget: RecordBudget::new(cipher, aes_gcm_records),
            retire,
        }
    }

    fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        poll_send(&mut self.tls, &self.stream, cx)
    }

    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            ready!(self.stream.poll_read_ready(cx))?;
            match self.tls.read_tls(&mut Socket(&self.stream)) {
                Ok(_) => return Poll::Ready(self.process()),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }

    fn process(&mut self) -> io::Result<()> {
        match self.tls.process_new_packets() {
            Ok(_) => Ok(()),
            Err(error) => {
                let _ = self.tls.write_tls(&mut Socket(&self.stream));
                Err(io::Error::new(io::ErrorKind::InvalidData, error))
            }
        }
    }

    fn count_records(&mut self, accepted: usize) {
        self.records += accepted.div_ceil(RECORD_PLAINTEXT_LEN) as u64;
        if let Counted::Retiring = self.budget.counted(self.records) {
            self.retire.retire();
        }
    }

    fn poll_write_plain(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let offered = bufs.iter().any(|buf| !buf.is_empty());
        loop {
            let accepted = self.tls.writer().write_vectored(bufs)?;
            if accepted > 0 || !offered {
                self.count_records(accepted);
                return match self.poll_send(cx) {
                    Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
                    _ => Poll::Ready(Ok(accepted)),
                };
            }
            if !self.tls.wants_write() {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            ready!(self.poll_send(cx))?;
        }
    }
}

impl AsRawFd for UserTls {
    fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

impl AsyncRead for UserTls {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            match this.tls.reader().read(buf.initialize_unfilled()) {
                Ok(read) => {
                    buf.advance(read);
                    return Poll::Ready(Ok(()));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    ready!(this.poll_receive(cx))?;
                }
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }
}

impl AsyncWrite for UserTls {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_plain(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().poll_write_plain(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().poll_send(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Closing::Open = this.closing {
            this.tls.send_close_notify();
            this.closing = Closing::Notified;
        }
        ready!(this.poll_send(cx))?;
        Pin::new(&mut this.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tls::{
            AES_GCM_RECORDS,
            certified::{Certified, provider},
            fixtures::{self, ONLY_TLS12},
            handshake::{Handshake, Secured},
        },
        rustls::{ClientConfig, ClientConnection, Stream, pki_types::ServerName},
        std::{
            cell::Cell,
            net::TcpStream as StdTcpStream,
            sync::Arc,
            thread::{self, JoinHandle},
            time::Duration,
        },
        tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
            time::timeout,
        },
    };

    const BOUND: Duration = Duration::from_secs(5);
    const STALLED: Duration = Duration::from_millis(200);
    const PING: &[u8] = b"ping";
    const PONG: &[u8] = b"pong";
    const SLICE: usize = 1 << 20;
    const SLICES: usize = 4;
    const ENCRYPTION_SLACK: usize = 1 << 10;
    const TINY_LIMIT: u64 = 8;

    #[derive(Default)]
    struct Retirements(Cell<usize>);

    impl Retire for Retirements {
        fn retire(&self) {
            self.0.set(self.0.get() + 1);
        }
    }

    type Client = fn(ClientConnection, StdTcpStream) -> Vec<u8>;

    fn pinging(tls: &mut ClientConnection, socket: &mut StdTcpStream) {
        Stream::new(tls, socket).write_all(PING).unwrap();
    }

    fn reading_to_the_end(mut tls: ClientConnection, mut socket: StdTcpStream) -> Vec<u8> {
        pinging(&mut tls, &mut socket);
        let mut received = Vec::new();
        Stream::new(&mut tls, &mut socket)
            .read_to_end(&mut received)
            .unwrap();
        received
    }

    fn never_reading(mut tls: ClientConnection, mut socket: StdTcpStream) -> Vec<u8> {
        pinging(&mut tls, &mut socket);
        thread::sleep(BOUND);
        Vec::new()
    }

    async fn user_space(
        config: Arc<ClientConfig>,
        records: u64,
        client: Client,
    ) -> (UserTls, Rc<Retirements>, JoinHandle<Vec<u8>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let client = thread::spawn(move || {
            let socket = StdTcpStream::connect(address).unwrap();
            let name = ServerName::try_from("localhost").unwrap();
            client(ClientConnection::new(config, name).unwrap(), socket)
        });
        let (stream, _) = listener.accept().await.unwrap();
        let server = Certified::load(fixtures::files(), provider(&Cipher::ALL))
            .unwrap()
            .current();
        let Secured::User(user) = Handshake::new(stream, server, BOUND)
            .unwrap()
            .await
            .unwrap()
        else {
            panic!("a TLS 1.2 connection stays in user space");
        };
        let retirements = Rc::new(Retirements::default());
        let mut served = UserTls::new(user, records, retirements.clone());
        let mut ping = [0; PING.len()];
        served.read_exact(&mut ping).await.unwrap();
        assert_eq!(ping, PING);
        (served, retirements, client)
    }

    fn tls12(ciphers: &[Cipher]) -> Arc<ClientConfig> {
        fixtures::client_config(ciphers, ONLY_TLS12)
    }

    #[tokio::test]
    async fn a_tls_1_2_client_is_served_in_user_space_and_closed_with_close_notify() {
        let (mut served, retirements, client) =
            user_space(tls12(&Cipher::ALL), AES_GCM_RECORDS, reading_to_the_end).await;

        served.write_all(PONG).await.unwrap();
        served.shutdown().await.unwrap();

        let received = tokio::task::spawn_blocking(move || client.join().unwrap())
            .await
            .unwrap();
        assert_eq!(received, PONG);
        assert_eq!(retirements.0.get(), 0);
    }

    #[tokio::test]
    async fn a_never_reading_tls_1_2_client_holds_at_most_the_buffer_limit_in_rustls() {
        let (mut served, _, _client) =
            user_space(tls12(&Cipher::ALL), AES_GCM_RECORDS, never_reading).await;
        let shared = vec![7; SLICE];
        let slices = [IoSlice::new(&shared); SLICES];

        let mut accepted = 0;
        while let Ok(written) = timeout(STALLED, served.write_vectored(&slices)).await {
            accepted += written.unwrap();
        }
        let mut held = Vec::new();
        while served.tls.wants_write() {
            served.tls.write_tls(&mut held).unwrap();
        }

        assert!(accepted > 0);
        assert!(!held.is_empty());
        assert!(
            held.len() <= BUFFER_LIMIT + ENCRYPTION_SLACK,
            "{}",
            held.len()
        );
    }

    #[tokio::test]
    async fn an_aes_gcm_tls_1_2_connection_retires_once_at_three_quarters_of_its_limit() {
        for (cipher, retired) in [(Cipher::Aes128Gcm, 1), (Cipher::Chacha20Poly1305, 0)] {
            let (mut served, retirements, client) =
                user_space(tls12(&[cipher]), TINY_LIMIT, reading_to_the_end).await;

            for _ in 0..TINY_LIMIT {
                served.write_all(&[1; RECORD_PLAINTEXT_LEN]).await.unwrap();
            }
            served.shutdown().await.unwrap();

            let received = tokio::task::spawn_blocking(move || client.join().unwrap())
                .await
                .unwrap();
            assert_eq!(received.len(), TINY_LIMIT as usize * RECORD_PLAINTEXT_LEN);
            assert_eq!(retirements.0.get(), retired, "{cipher:?}");
        }
    }
}
