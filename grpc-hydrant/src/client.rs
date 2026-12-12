//! A client for the wire format of [`Events`](crate::Events): connect, subscribe from a position, read updates until the server closes the stream.

use {
    crate::events::{RESUME_HEADER, SUBSCRIBE, Subscribe},
    bytes::Bytes,
    hydrant::{Event, wincode},
    std::{error::Error, fmt, marker::PhantomData},
    tokio_stream::{StreamExt, once, pending},
    tonic::{
        Request, Status, Streaming,
        client::Grpc,
        codec::CompressionEncoding,
        codegen::http::uri::PathAndQuery,
        metadata::MetadataMap,
        transport::{Channel, Error as TransportError},
    },
    tonic_prost::ProstCodec,
};

const MAX_MESSAGE_BYTES: usize = 64 << 20;
const COMPRESSIONS: [CompressionEncoding; 2] =
    [CompressionEncoding::Zstd, CompressionEncoding::Gzip];

/// A connection to a server of [`Events<E>`](crate::Events). It accepts zstd and gzip responses, and messages of up to 64 MiB.
pub struct Client<E> {
    grpc: Grpc<Channel>,
    event: PhantomData<fn() -> E>,
}

/// The updates of one subscription, in the order the server sent them. Dropping it closes the stream.
pub struct Updates<E> {
    stream: Streaming<Wire>,
    event: PhantomData<fn() -> E>,
}

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[non_exhaustive]
pub struct Update<E> {
    /// The event header, decoded.
    pub header: E,
    /// The event payload.
    pub payload: Bytes,
}

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug)]
#[non_exhaustive]
pub struct Closed {
    /// The status the stream ended with.
    pub status: Status,
    /// The position to subscribe from to continue, when the server named one in the `x-hydrant-resume` trailer.
    pub resume: Option<u64>,
}

/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConnectError {
    /// The endpoint is not a valid URI. Holds the endpoint as given.
    Endpoint(String),
    /// The connection could not be established.
    Transport(TransportError),
}

#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Wire {
    #[prost(bytes = "vec", tag = "1")]
    pub(crate) header: Vec<u8>,
    #[prost(bytes = "bytes", tag = "2")]
    pub(crate) payload: Bytes,
}

impl<E: Event> Client<E> {
    /// Connects to `endpoint`, a URI such as `http://127.0.0.1:9000`.
    ///
    /// # Errors
    ///
    /// [`ConnectError::Endpoint`] for an endpoint that is not a URI, [`ConnectError::Transport`] when the connection fails.
    pub async fn connect(endpoint: &str) -> Result<Self, ConnectError> {
        let channel = Channel::from_shared(endpoint.to_owned())
            .map_err(|_| ConnectError::Endpoint(endpoint.to_owned()))?
            .connect()
            .await?;
        Ok(Self {
            grpc: accepting(Grpc::new(channel).max_decoding_message_size(MAX_MESSAGE_BYTES)),
            event: PhantomData,
        })
    }

    /// Opens a subscription: `Some(position)` replays from that position, `None` delivers only the events that follow.
    ///
    /// # Errors
    ///
    /// `UNAVAILABLE` when the connection is gone, or the status of a server that answered with no stream. A refusal the server sends on the stream, such as a position it no longer holds, arrives from [`Updates::next`].
    pub async fn subscribe(&mut self, from: Option<u64>) -> Result<Updates<E>, Closed> {
        self.grpc
            .ready()
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let requests = once(Subscribe { from }).chain(pending());
        let stream = self
            .grpc
            .streaming(
                Request::new(requests),
                PathAndQuery::from_static(SUBSCRIBE),
                ProstCodec::<Subscribe, Wire>::default(),
            )
            .await?
            .into_inner();
        Ok(Updates {
            stream,
            event: PhantomData,
        })
    }
}

impl<E: Event> Updates<E> {
    /// Waits for the next update, skipping keepalive pings. `Ok(None)` is a stream the server ended with status `OK`.
    ///
    /// # Errors
    ///
    /// The status the server closed the stream with and the position to resume from when it named one, or `DATA_LOSS` for a header that does not decode as `E`.
    pub async fn next(&mut self) -> Result<Option<Update<E>>, Closed> {
        while let Some(wire) = self.stream.message().await? {
            if let Some(update) = wire.into_update()? {
                return Ok(Some(update));
            }
        }
        Ok(None)
    }
}

fn accepting(grpc: Grpc<Channel>) -> Grpc<Channel> {
    COMPRESSIONS
        .into_iter()
        .fold(grpc, |grpc, encoding| grpc.accept_compressed(encoding))
}

impl Wire {
    pub(crate) fn into_update<E: Event>(self) -> Result<Option<Update<E>>, Closed> {
        if self.header.is_empty() {
            return Ok(None);
        }
        let header = wincode::deserialize(&self.header)
            .map_err(|error| Status::data_loss(format!("undecodable event header: {error}")))?;
        Ok(Some(Update {
            header,
            payload: self.payload,
        }))
    }
}

impl Closed {
    fn resume_in(metadata: &MetadataMap) -> Option<u64> {
        metadata.get(RESUME_HEADER)?.to_str().ok()?.parse().ok()
    }
}

impl From<Status> for Closed {
    fn from(status: Status) -> Self {
        let resume = Self::resume_in(status.metadata());
        Self { status, resume }
    }
}

impl fmt::Display for Closed {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "stream closed: {}", self.status)?;
        match self.resume {
            Some(position) => write!(out, " (resume from {position})"),
            None => Ok(()),
        }
    }
}

impl Error for Closed {}

impl From<TransportError> for ConnectError {
    fn from(error: TransportError) -> Self {
        Self::Transport(error)
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Endpoint(endpoint) => write!(out, "invalid endpoint {endpoint}"),
            Self::Transport(error) => write!(out, "cannot connect: {error}"),
        }
    }
}

impl Error for ConnectError {}

#[cfg(test)]
mod tests {
    use {
        super::*,
        hydrant::wincode::{SchemaRead, SchemaWrite},
        prost::Message,
        tonic::{Code, metadata::MetadataValue},
    };

    #[derive(Clone, Copy, Debug, PartialEq, SchemaRead, SchemaWrite)]
    #[wincode(crate = "hydrant::wincode")]
    struct Tick {
        id: u64,
    }

    impl Event for Tick {
        const STREAM: &str = "client.tests";
        const MAX_PAYLOAD: usize = 16;

        fn position(&self) -> u64 {
            self.id
        }
    }

    fn wire(header: &[u8], payload: &[u8]) -> Wire {
        Wire {
            header: header.to_vec(),
            payload: Bytes::copy_from_slice(payload),
        }
    }

    fn status_with_resume(value: &str) -> Status {
        let mut status = Status::unavailable("gone");
        status
            .metadata_mut()
            .insert(RESUME_HEADER, MetadataValue::try_from(value).unwrap());
        status
    }

    #[test]
    fn subscribe_encodes_from() {
        assert_eq!(
            Subscribe { from: Some(300) }.encode_to_vec(),
            [0x08, 0xAC, 0x02]
        );
        assert_eq!(Subscribe { from: Some(0) }.encode_to_vec(), [0x08, 0x00]);
        assert!(Subscribe { from: None }.encode_to_vec().is_empty());
    }

    #[test]
    fn subscribe_decodes_from() {
        assert_eq!(
            Subscribe::decode(&[0x08, 0xAC, 0x02][..]).unwrap().from,
            Some(300)
        );
        assert_eq!(Subscribe::decode(&[][..]).unwrap().from, None);
    }

    #[test]
    fn update_round_trips_against_known_bytes() {
        let bytes = [0x0A, 0x02, 0x01, 0x02, 0x12, 0x01, 0x03];
        assert_eq!(wire(&[1, 2], &[3]).encode_to_vec(), bytes);
        assert_eq!(Wire::decode(&bytes[..]).unwrap(), wire(&[1, 2], &[3]));
    }

    #[test]
    fn ping_encodes_without_header() {
        let ping = Wire::decode(&[0x12, 0x01, 0x09][..]).unwrap();
        assert!(ping.header.is_empty());
        assert_eq!(&ping.payload[..], [9]);
    }

    #[test]
    fn header_decodes_into_event() {
        let header = wincode::serialize(&Tick { id: 7 }).unwrap();
        let update = wire(&header, b"abc")
            .into_update::<Tick>()
            .unwrap()
            .unwrap();
        assert_eq!(update.header, Tick { id: 7 });
        assert_eq!(&update.payload[..], b"abc");
    }

    #[test]
    fn empty_header_is_skipped() {
        assert!(wire(&[], b"abc").into_update::<Tick>().unwrap().is_none());
    }

    #[test]
    fn undecodable_header_is_data_loss() {
        let closed = wire(&[1, 2, 3], &[]).into_update::<Tick>().err().unwrap();
        assert_eq!(closed.status.code(), Code::DataLoss);
        assert_eq!(closed.resume, None);
    }

    #[test]
    fn closed_reads_resume_metadata() {
        assert_eq!(Closed::from(status_with_resume("42")).resume, Some(42));
    }

    #[test]
    fn closed_ignores_malformed_resume() {
        assert_eq!(Closed::from(status_with_resume("soon")).resume, None);
        assert_eq!(Closed::from(Status::internal("x")).resume, None);
    }

    #[test]
    fn closed_displays_status_and_resume() {
        let text = Closed::from(status_with_resume("42")).to_string();
        assert!(text.contains("gone") && text.contains("42"), "{text}");
    }
}
