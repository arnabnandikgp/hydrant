use {
    rustls::{ExtractedSecrets, ProtocolVersion, ServerConfig, ServerConnection},
    std::{
        future::Future,
        io::{self, IoSlice, Read, Write},
        pin::Pin,
        sync::Arc,
        task::{Context, Poll, ready},
        time::Duration,
    },
    tokio::{
        net::TcpStream,
        time::{Sleep, sleep},
    },
};

const HEADER_LEN: usize = 5;
const LENGTH_AT: usize = 3;
const READ_CHUNK: usize = 4096;

pub struct Negotiated {
    pub stream: TcpStream,
    pub version: ProtocolVersion,
    pub secrets: ExtractedSecrets,
}

pub struct UserSpace {
    pub stream: TcpStream,
    pub tls: ServerConnection,
}

pub enum Secured {
    Kernel(Negotiated),
    User(Box<UserSpace>),
}

#[derive(Default)]
struct Boundary {
    header: [u8; HEADER_LEN],
    filled: usize,
    body_left: usize,
}

impl Boundary {
    fn allowance(&self) -> usize {
        match self.filled {
            HEADER_LEN => self.body_left,
            filled => HEADER_LEN - filled,
        }
    }

    fn advance(&mut self, bytes: &[u8]) {
        match self.filled {
            HEADER_LEN => self.body_left -= bytes.len(),
            filled => {
                self.header[filled..filled + bytes.len()].copy_from_slice(bytes);
                self.filled += bytes.len();
                let length = [self.header[LENGTH_AT], self.header[LENGTH_AT + 1]];
                self.body_left = usize::from(u16::from_be_bytes(length));
            }
        }
        if self.filled == HEADER_LEN && self.body_left == 0 {
            *self = Self::default();
        }
    }
}

pub struct Socket<'a>(pub &'a TcpStream);

impl Read for Socket<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.try_read(buf)
    }
}

impl Write for Socket<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.try_write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.0.try_write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Session {
    stream: TcpStream,
    tls: ServerConnection,
    boundary: Boundary,
}

pub struct Handshake {
    session: Option<Session>,
    deadline: Pin<Box<Sleep>>,
}

impl Handshake {
    pub fn new(stream: TcpStream, config: Arc<ServerConfig>, bound: Duration) -> io::Result<Self> {
        let tls = ServerConnection::new(config).map_err(io::Error::other)?;
        Ok(Self {
            session: Some(Session {
                stream,
                tls,
                boundary: Boundary::default(),
            }),
            deadline: Box::pin(sleep(bound)),
        })
    }
}

impl Future for Handshake {
    type Output = io::Result<Secured>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        if this.deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        let Some(session) = &mut this.session else {
            return Poll::Ready(Err(io::ErrorKind::NotConnected.into()));
        };
        ready!(session.poll_handshake(cx))?;
        Poll::Ready(
            this.session
                .take()
                .map_or_else(|| Err(io::ErrorKind::NotConnected.into()), Session::secured),
        )
    }
}

impl Session {
    fn poll_handshake(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            ready!(self.poll_send(cx))?;
            if !self.tls.is_handshaking() {
                return Poll::Ready(Ok(()));
            }
            ready!(self.poll_receive(cx))?;
        }
    }

    fn poll_send(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        poll_send(&mut self.tls, &self.stream, cx)
    }

    fn poll_receive(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut chunk = [0; READ_CHUNK];
        loop {
            ready!(self.stream.poll_read_ready(cx))?;
            let allowed = self.boundary.allowance().min(READ_CHUNK);
            match self.stream.try_read(&mut chunk[..allowed]) {
                Ok(0) => return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into())),
                Ok(read) => {
                    self.boundary.advance(&chunk[..read]);
                    return Poll::Ready(self.process(&chunk[..read]));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
    }

    fn process(&mut self, received: &[u8]) -> io::Result<()> {
        let mut rest = received;
        while !rest.is_empty() {
            self.tls.read_tls(&mut rest)?;
            if let Err(error) = self.tls.process_new_packets() {
                let _ = self.tls.write_tls(&mut Socket(&self.stream));
                return Err(io::Error::new(io::ErrorKind::InvalidData, error));
            }
        }
        Ok(())
    }

    fn secured(self) -> io::Result<Secured> {
        match self.tls.protocol_version() {
            Some(ProtocolVersion::TLSv1_3) => self.negotiated().map(Secured::Kernel),
            Some(_) => Ok(Secured::User(Box::new(UserSpace {
                stream: self.stream,
                tls: self.tls,
            }))),
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }

    fn negotiated(self) -> io::Result<Negotiated> {
        let version = self
            .tls
            .protocol_version()
            .ok_or(io::ErrorKind::NotConnected)?;
        let secrets = self
            .tls
            .dangerous_extract_secrets()
            .map_err(io::Error::other)?;
        Ok(Negotiated {
            stream: self.stream,
            version,
            secrets,
        })
    }
}

pub fn poll_send(
    tls: &mut ServerConnection,
    stream: &TcpStream,
    cx: &mut Context<'_>,
) -> Poll<io::Result<()>> {
    while tls.wants_write() {
        ready!(stream.poll_write_ready(cx))?;
        match tls.write_tls(&mut Socket(stream)) {
            Err(error) if error.kind() != io::ErrorKind::WouldBlock => {
                return Poll::Ready(Err(error));
            }
            _ => {}
        }
    }
    Poll::Ready(Ok(()))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tls::{
            certified::{Certified, provider},
            crypto_info::{Cipher, CryptoInfo},
            fixtures,
        },
        rustls::{
            ClientConfig, ClientConnection, ConnectionTrafficSecrets, ContentType, Stream,
            crypto::{cipher::InboundOpaqueMessage, ring::cipher_suite},
            pki_types::ServerName,
        },
        std::{
            net::{SocketAddr, TcpStream as StdTcpStream},
            thread::{self, JoinHandle},
        },
        tokio::{io::AsyncReadExt, net::TcpListener},
    };

    const BOUND: Duration = Duration::from_secs(5);
    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const SEQUENCE_LEN: usize = 8;
    const APPLICATION_DATA: u8 = 23;

    fn server_config() -> Arc<ServerConfig> {
        Certified::load(fixtures::files(), provider(&Cipher::ALL))
            .unwrap()
            .current()
    }

    fn aes_128_client() -> Arc<ClientConfig> {
        fixtures::client_config(&[Cipher::Aes128Gcm], fixtures::ONLY_TLS13)
    }

    fn client_sending_preface(
        address: SocketAddr,
        config: Arc<ClientConfig>,
    ) -> JoinHandle<(ProtocolVersion, ExtractedSecrets)> {
        thread::spawn(move || {
            let mut socket = StdTcpStream::connect(address).unwrap();
            let name = ServerName::try_from("localhost").unwrap();
            let mut tls = ClientConnection::new(config, name).unwrap();
            Stream::new(&mut tls, &mut socket)
                .write_all(PREFACE)
                .unwrap();
            let version = tls.protocol_version().unwrap();
            (version, tls.dangerous_extract_secrets().unwrap())
        })
    }

    async fn negotiated_with(config: Arc<ClientConfig>) -> (Negotiated, ExtractedSecrets) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = client_sending_preface(listener.local_addr().unwrap(), config);
        let (stream, _) = listener.accept().await.unwrap();
        let Secured::Kernel(negotiated) = Handshake::new(stream, server_config(), BOUND)
            .unwrap()
            .await
            .unwrap()
        else {
            panic!("a TLS 1.3 connection is handed to the kernel");
        };
        let (version, client) = tokio::task::spawn_blocking(move || client.join().unwrap())
            .await
            .unwrap();
        assert_eq!(version, negotiated.version);
        (negotiated, client)
    }

    fn kernel_bytes(
        version: ProtocolVersion,
        secrets: &(u64, ConnectionTrafficSecrets),
    ) -> Vec<u8> {
        CryptoInfo::of(version, secrets)
            .unwrap()
            .as_bytes()
            .to_vec()
    }

    fn without_sequence(bytes: &[u8]) -> &[u8] {
        &bytes[..bytes.len() - SEQUENCE_LEN]
    }

    async fn next_record(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut header = [0; HEADER_LEN];
        stream.read_exact(&mut header).await.unwrap();
        let mut payload = vec![0; usize::from(u16::from_be_bytes([header[3], header[4]]))];
        stream.read_exact(&mut payload).await.unwrap();
        (header[0], payload)
    }

    #[tokio::test]
    async fn a_tls_1_3_handshake_leaves_the_client_application_data_in_the_socket_for_the_kernel() {
        let (mut negotiated, client) = negotiated_with(aes_128_client()).await;
        let version = negotiated.version;

        assert_eq!(version, ProtocolVersion::TLSv1_3);
        assert_eq!(
            kernel_bytes(version, &negotiated.secrets.tx),
            kernel_bytes(version, &client.rx)
        );
        let (server_rx, client_tx) = (
            kernel_bytes(version, &negotiated.secrets.rx),
            kernel_bytes(version, &client.tx),
        );
        assert_eq!(without_sequence(&server_rx), without_sequence(&client_tx));
        assert_eq!((negotiated.secrets.rx.0, client.tx.0), (0, 1));

        let (kind, mut payload) = next_record(&mut negotiated.stream).await;
        let ConnectionTrafficSecrets::Aes128Gcm { key, iv } = negotiated.secrets.rx.1 else {
            panic!("the client offered only AES-128-GCM");
        };
        let mut decrypter = cipher_suite::TLS13_AES_128_GCM_SHA256
            .tls13()
            .unwrap()
            .aead_alg
            .decrypter(key, iv);
        let opaque = InboundOpaqueMessage::new(
            ContentType::ApplicationData,
            ProtocolVersion::TLSv1_2,
            &mut payload,
        );
        let plain = decrypter.decrypt(opaque, 0).unwrap();

        assert_eq!(kind, APPLICATION_DATA);
        assert_eq!(plain.payload, PREFACE);
    }

    #[tokio::test]
    async fn a_client_offering_every_cipher_is_served_chacha20_poly1305() {
        let everything = fixtures::client_config(&Cipher::ALL, fixtures::ONLY_TLS13);

        let (negotiated, _) = negotiated_with(everything).await;

        assert!(matches!(
            negotiated.secrets.tx.1,
            ConnectionTrafficSecrets::Chacha20Poly1305 { .. }
        ));
    }

    #[tokio::test]
    async fn a_plaintext_http2_client_fails_the_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client.write_all(PREFACE).unwrap();
        let (stream, _) = listener.accept().await.unwrap();

        let Err(refused) = Handshake::new(stream, server_config(), BOUND)
            .unwrap()
            .await
        else {
            panic!("the handshake must fail");
        };

        assert_eq!(refused.kind(), io::ErrorKind::InvalidData);
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_client_times_out_at_the_bound() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().await.unwrap();

        let Err(refused) = Handshake::new(stream, server_config(), BOUND)
            .unwrap()
            .await
        else {
            panic!("the handshake must fail");
        };

        assert_eq!(refused.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn reads_never_cross_the_end_of_the_current_record() {
        let mut boundary = Boundary::default();
        let mut feed = |bytes: &[u8]| {
            boundary.advance(bytes);
            boundary.allowance()
        };

        assert_eq!(feed(&[22, 3]), 3);
        assert_eq!(feed(&[3, 0, 2]), 2);
        assert_eq!(feed(&[7]), 1);
        assert_eq!(feed(&[8]), HEADER_LEN);
        assert_eq!(feed(&[21, 3, 3, 0, 0]), HEADER_LEN);
    }
}
