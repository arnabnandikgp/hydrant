use {
    super::support::grpc_messages,
    crate::wire,
    bytes::Bytes,
    http::{HeaderMap, Request, Response, header::CONTENT_TYPE},
    http_body::{Body as HttpBody, Frame},
    hydrant_grpc::{
        connection::{Connection, Keepalive},
        frames::HTTP2_FRAME_SIZE,
        http2::Served,
        streams::Streams,
    },
    hyper::{body::Incoming, service::Service},
    prost::Message,
    std::{
        collections::VecDeque,
        convert::Infallible,
        future::{Ready, ready},
        io::{self, IoSlice},
        mem,
        net::SocketAddr,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Context, Poll, ready},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpSocket,
        sync::watch,
        task::LocalSet,
    },
    tokio_stream::iter,
    tonic::transport::Channel,
    yellowstone_grpc_proto::geyser::{
        SubscribeRequest, SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
        geyser_client::GeyserClient, subscribe_update::UpdateOneof,
    },
};

const SILENCE_LIMIT: Duration = Duration::from_secs(5);

const FRAMES_PER_WRITE: usize = 32;
const WRITE_CHUNK: usize = 2 * HTTP2_FRAME_SIZE;
const CLIENT_WINDOW: u32 = 16 << 20;
const CONTROL_WRITES: usize = 6;
const SEND_BUFFER: u32 = 8192;

// h2 resumes a write the socket took only part of; the resumption is the same write
struct Counting<S> {
    inner: S,
    writes: Arc<AtomicUsize>,
    unwritten: usize,
}

impl<S> Counting<S> {
    fn new(inner: S, writes: Arc<AtomicUsize>) -> Self {
        Self {
            inner,
            writes,
            unwritten: 0,
        }
    }

    fn written(&mut self, offered: usize, accepted: usize) {
        if self.unwritten == 0 {
            self.writes.fetch_add(1, Relaxed);
        }
        self.unwritten = offered - accepted;
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Counting<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Counting<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?;
        self.written(buf.len(), written);
        Poll::Ready(Ok(written))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = ready!(Pin::new(&mut self.inner).poll_write_vectored(cx, bufs))?;
        self.written(bufs.iter().map(|buf| buf.len()).sum(), written);
        Poll::Ready(Ok(written))
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct Burst {
    chunks: VecDeque<Bytes>,
    finished: bool,
}

impl HttpBody for Burst {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if let Some(bytes) = self.chunks.pop_front() {
            return Poll::Ready(Some(Ok(Frame::data(bytes))));
        }
        if mem::replace(&mut self.finished, true) {
            return Poll::Ready(None);
        }
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", "0".parse().unwrap());
        Poll::Ready(Some(Ok(Frame::trailers(trailers))))
    }
}

#[derive(Clone)]
struct Reply {
    messages: Bytes,
    chunk_len: usize,
}

impl Service<Request<Incoming>> for Reply {
    type Response = Response<Burst>;
    type Error = Infallible;
    type Future = Ready<Result<Response<Burst>, Infallible>>;

    fn call(&self, _: Request<Incoming>) -> Self::Future {
        let mut response = Response::new(Burst {
            chunks: self
                .messages
                .chunks(self.chunk_len)
                .map(Bytes::copy_from_slice)
                .collect(),
            finished: false,
        });
        response
            .headers_mut()
            .insert(CONTENT_TYPE, "application/grpc".parse().unwrap());
        ready(Ok(response))
    }
}

async fn received_count(address: SocketAddr) -> usize {
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .initial_stream_window_size(CLIENT_WINDOW)
        .initial_connection_window_size(CLIENT_WINDOW)
        .connect()
        .await
        .unwrap();
    let mut stream = GeyserClient::new(channel)
        .subscribe(iter([SubscribeRequest::default()]))
        .await
        .unwrap()
        .into_inner();
    let mut received = 0;
    while stream.message().await.unwrap().is_some() {
        received += 1;
    }
    received
}

async fn writes_to_send(reply: Reply) -> (usize, usize) {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_send_buffer_size(SEND_BUFFER).unwrap();
    socket.bind(([127, 0, 0, 1], 0).into()).unwrap();
    let listener = socket.listen(1).unwrap();
    let client = tokio::spawn(received_count(listener.local_addr().unwrap()));
    let writes = Arc::new(AtomicUsize::new(0));
    let connection = Connection::new(
        Counting::new(listener.accept().await.unwrap().0, Arc::clone(&writes)),
        SILENCE_LIMIT,
    );
    assert!(connection.is_write_vectored());
    let (_drain, drained) = watch::channel(());
    let server = LocalSet::new();
    let served = server.spawn_local(Served::new(
        connection,
        reply,
        Streams::default(),
        Keepalive::default(),
        drained,
    ));

    let received = server.run_until(client).await.unwrap();

    served.abort();
    (received, writes.load(Relaxed))
}

#[tokio::test]
async fn a_burst_of_small_messages_costs_one_write_per_body_chunk() {
    const MESSAGES: i32 = 20_000;
    let messages = grpc_messages((0..MESSAGES).map(wire::pong));
    let budget = messages.len().div_ceil(WRITE_CHUNK) + CONTROL_WRITES;

    let (received, writes) = writes_to_send(Reply {
        messages,
        chunk_len: WRITE_CHUNK,
    })
    .await;

    assert_eq!(received, MESSAGES as usize);
    assert!(writes <= budget, "{writes} writes, budget {budget}");
}

#[tokio::test]
async fn a_large_message_costs_one_write_per_thirty_two_frames() {
    let account = SubscribeUpdate {
        update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
            account: Some(SubscribeUpdateAccountInfo {
                data: vec![7; 1 << 20],
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let messages = grpc_messages([account.encode_to_vec()]);
    let budget = messages.len().div_ceil(FRAMES_PER_WRITE * HTTP2_FRAME_SIZE) + CONTROL_WRITES;

    let (received, writes) = writes_to_send(Reply {
        chunk_len: messages.len(),
        messages,
    })
    .await;

    assert_eq!(received, 1);
    assert!(writes <= budget, "{writes} writes, budget {budget}");
}
