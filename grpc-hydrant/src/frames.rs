//! gRPC message framing: the traits a wire format writes its messages through, and the implementation that sends them uncompressed.

use {
    bytes::{BufMut, Bytes, BytesMut},
    hydrant::journal::PayloadRef,
    std::{
        collections::VecDeque,
        iter,
        task::{Context, Poll},
    },
};

/// The default HTTP/2 maximum frame size, in bytes. A payload held in shared memory that is at least this long is sent by reference; a shorter one is copied.
pub const HTTP2_FRAME_SIZE: usize = 16_384;
pub(crate) const FRAME_HEADER_LEN: usize = 5;
pub(crate) const FLUSH_LEN: usize = 2 * HTTP2_FRAME_SIZE;

/// The outgoing gRPC messages of one stream: the protocol pushes messages and the stream's body takes the bytes to send.
///
/// [`Frames`] sends them as they are. The server uses a compressing implementation of its own for a client that negotiated gzip or zstd.
pub trait Framing {
    /// Appends one message whose bytes are `head` followed by `body`, behind the 5-byte gRPC prefix.
    fn push(&mut self, head: impl Head, body: impl Pieces);
    /// Appends one message that is already encoded, behind the 5-byte gRPC prefix. The bytes are copied.
    fn push_message(&mut self, message: &[u8]);
    /// True when enough is buffered to be worth sending without waiting for more.
    fn is_ready(&self) -> bool;
    /// The next chunk of bytes to send, in the order pushed, or `None` when nothing is buffered.
    fn take(&mut self) -> Option<Bytes>;

    /// [`take`](Self::take) for an implementation that may have to be polled again before it has a chunk. The default never returns `Pending`.
    #[inline(always)]
    fn poll_take(&mut self, _: &Context<'_>) -> Poll<Option<Bytes>> {
        Poll::Ready(self.take())
    }
}

/// The part of a message the protocol encodes itself, written before the payload: field tags, lengths and the event header.
pub trait Head {
    /// Must equal the number of bytes `put` writes.
    fn len(&self) -> usize;
    /// Writes the head to `out`.
    fn put(&self, out: &mut impl BufMut);

    /// True when the head is no bytes.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The payload of a message, as one or more runs of bytes.
pub trait Pieces {
    /// Must equal the total length of the pieces either iterator yields.
    fn len(&self) -> usize;
    /// The pieces borrowed, to be copied or compressed.
    fn copied(&self) -> impl Iterator<Item = &[u8]>;
    /// Some only when the bytes are shared memory, and then the same bytes as `copied`, in the same order.
    fn shared(&self) -> Option<impl Iterator<Item = Bytes>>;

    /// True when the payload is no bytes.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Head for &[u8] {
    #[inline]
    fn len(&self) -> usize {
        <[u8]>::len(self)
    }

    #[inline]
    fn put(&self, out: &mut impl BufMut) {
        out.put_slice(self);
    }
}

impl Head for () {
    #[inline]
    fn len(&self) -> usize {
        0
    }

    #[inline]
    fn put(&self, _: &mut impl BufMut) {}
}

impl Pieces for PayloadRef<'_> {
    #[inline]
    fn len(&self) -> usize {
        PayloadRef::len(self)
    }

    #[inline]
    fn copied(&self) -> impl Iterator<Item = &[u8]> {
        iter::once(self.bytes())
    }

    #[inline]
    fn shared(&self) -> Option<impl Iterator<Item = Bytes>> {
        match self {
            Self::Large(large) => Some(iter::once(large.share())),
            Self::Inline(_) => None,
        }
    }
}

/// [`Framing`] without compression. Messages are copied into one buffer, except a shared payload of at least [`HTTP2_FRAME_SIZE`] bytes, which is queued by reference between the copied bytes around it.
#[derive(Default)]
pub struct Frames {
    small: BytesMut,
    ready: VecDeque<Bytes>,
}

#[inline]
fn goes_by_reference(len: usize) -> bool {
    len >= HTTP2_FRAME_SIZE
}

impl Framing for Frames {
    fn push(&mut self, head: impl Head, body: impl Pieces) {
        let (head_len, body_len) = (head.len(), body.len());
        self.small
            .reserve(FRAME_HEADER_LEN + head_len + body_len.min(HTTP2_FRAME_SIZE));
        self.start_message(head_len + body_len);
        head.put(&mut self.small);
        match goes_by_reference(body_len).then(|| body.shared()).flatten() {
            Some(parts) => parts.for_each(|part| self.append(&part)),
            None => body.copied().for_each(|part| self.small.put_slice(part)),
        }
    }

    #[inline]
    fn push_message(&mut self, message: &[u8]) {
        self.small.reserve(FRAME_HEADER_LEN + message.len());
        self.start_message(message.len());
        self.small.put_slice(message);
    }

    #[inline]
    fn is_ready(&self) -> bool {
        !self.ready.is_empty() || self.small.len() >= FLUSH_LEN
    }

    #[inline]
    fn take(&mut self) -> Option<Bytes> {
        if let Some(chunk) = self.ready.pop_front() {
            return Some(chunk);
        }
        (!self.small.is_empty()).then(|| self.small.split().freeze())
    }
}

impl Frames {
    #[inline]
    fn start_message(&mut self, len: usize) {
        self.small.put_u8(0);
        self.small.put_u32(len as u32);
    }

    #[inline]
    fn append(&mut self, part: &Bytes) {
        if goes_by_reference(part.len()) {
            self.seal_small();
            self.ready.push_back(part.clone());
        } else {
            self.small.put_slice(part);
        }
    }

    #[inline]
    fn seal_small(&mut self) {
        if !self.small.is_empty() {
            self.ready.push_back(self.small.split().freeze());
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use {super::*, hydrant::journal::Large};

    const NAME: &[u8] = b"name";
    const ROUNDS: usize = 200;

    pub(crate) fn payload(bytes: &Bytes) -> PayloadRef<'_> {
        match goes_by_reference(bytes.len()) {
            true => PayloadRef::Large(Large::whole(bytes)),
            false => PayloadRef::Inline(bytes),
        }
    }

    pub(crate) fn sample(len: usize) -> Bytes {
        (0..len).map(|index| (index / 5 % 199) as u8).collect()
    }

    fn drain(frames: &mut Frames) -> Vec<Bytes> {
        iter::from_fn(|| frames.take()).collect()
    }

    #[test]
    fn a_frame_carries_a_zero_flag_and_a_big_endian_length() {
        let mut frames = Frames::default();
        frames.push_message(b"abcde");
        assert_eq!(
            frames.take().unwrap(),
            &[0, 0, 0, 0, 5, b'a', b'b', b'c', b'd', b'e'][..]
        );
    }

    #[test]
    fn a_large_payload_goes_out_by_reference_between_the_small_messages_around_it() {
        let (small, large) = (sample(8), sample(HTTP2_FRAME_SIZE));
        let mut frames = Frames::default();
        frames.push(NAME, payload(&small));
        frames.push(NAME, payload(&large));
        frames.push(NAME, payload(&small));

        let chunks = drain(&mut frames);

        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[1].as_ptr(), large.as_ptr());
        assert!(chunks[2].ends_with(&small));
    }

    #[test]
    fn payloads_below_the_frame_size_are_copied_so_mixed_traffic_coalesces() {
        let mut frames = Frames::default();
        let mut total = 0;
        let mut chunks = 0;
        for _ in 0..ROUNDS {
            for size in [200, 3762, 200] {
                let message = sample(size);
                frames.push(NAME, payload(&message));
                total += FRAME_HEADER_LEN + NAME.len() + message.len();
                while frames.is_ready() {
                    chunks += 1;
                    frames.take().unwrap();
                }
            }
        }
        chunks += drain(&mut frames).len();

        assert!(chunks <= total / HTTP2_FRAME_SIZE + 1, "{chunks} chunks");
    }
}
