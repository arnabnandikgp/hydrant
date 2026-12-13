use {
    crate::{
        frames::{FLUSH_LEN, FRAME_HEADER_LEN, Framing, HTTP2_FRAME_SIZE, Head, Pieces},
        service::GRPC_ACCEPT_ENCODING,
    },
    bytes::{Buf, BufMut, Bytes, BytesMut},
    flate2::{Compress, Compression, Crc, FlushCompress, Status},
    http::{HeaderMap, HeaderValue},
    std::{
        collections::VecDeque,
        iter,
        task::{Context, Poll},
    },
    zstd::zstd_safe::{CCtx, CParameter, InBuffer, OutBuffer, WriteBuf, compress_bound},
};

const COMPRESSED: u8 = 1;
const GZIP_LEVEL: u32 = 6;
const GZIP_SLICE: usize = 32 * 1024;
const ZSTD_SLICE: usize = 256 * 1024;
const GZIP_HEADER: [u8; 10] = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
const GROWTH: usize = HTTP2_FRAME_SIZE;
const RETAINED: usize = 4 * FLUSH_LEN;
const ENCODER_FAILED: &str = "an encoder with room to write accepts any input";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Gzip,
    Zstd,
}

impl Encoding {
    pub fn header(self) -> HeaderValue {
        HeaderValue::from_static(match self {
            Self::Gzip => "gzip",
            Self::Zstd => "zstd",
        })
    }

    fn named(name: &str) -> Option<Self> {
        match name {
            "gzip" => Some(Self::Gzip),
            "zstd" => Some(Self::Zstd),
            _ => None,
        }
    }
}

pub fn negotiate(headers: &HeaderMap) -> Option<Encoding> {
    let accepted = headers.get(GRPC_ACCEPT_ENCODING)?.to_str().ok()?;
    accepted.split(',').map(str::trim).find_map(Encoding::named)
}

pub trait Encoder: Default {
    const SLICE: usize;

    fn begin(&mut self, out: &mut BytesMut, len: usize);
    fn feed(&mut self, out: &mut BytesMut, piece: &[u8]);
    fn finish(&mut self, out: &mut BytesMut);
}

#[derive(Default)]
pub struct Compressed<E> {
    out: BytesMut,
    head: Vec<u8>,
    encoder: E,
    spent: usize,
    open: Option<usize>,
    rest: VecDeque<Bytes>,
    later: VecDeque<Bytes>,
}

fn begin<E: Encoder>(out: &mut BytesMut, encoder: &mut E, len: usize) -> usize {
    let start = out.len();
    out.reserve(FRAME_HEADER_LEN + compress_bound(len));
    out.put_bytes(0, FRAME_HEADER_LEN);
    encoder.begin(out, len);
    start
}

fn end<E: Encoder>(out: &mut BytesMut, encoder: &mut E, start: usize) {
    encoder.finish(out);
    let written = out.len() - start - FRAME_HEADER_LEN;
    let mut header = &mut out[start..start + FRAME_HEADER_LEN];
    header.put_u8(COMPRESSED);
    header.put_u32(written as u32);
}

fn write<'a, E: Encoder>(
    out: &mut BytesMut,
    encoder: &mut E,
    len: usize,
    pieces: impl Iterator<Item = &'a [u8]>,
) {
    let start = begin(out, encoder, len);
    pieces.for_each(|piece| encoder.feed(out, piece));
    end(out, encoder, start);
}

#[inline]
fn make_room(out: &mut BytesMut) {
    if out.len() == out.capacity() {
        out.reserve(GROWTH);
    }
}

fn is_sliced<E: Encoder>(len: usize) -> bool {
    len >= E::SLICE
}

impl<E: Encoder> Compressed<E> {
    fn open(&mut self, len: usize, rest: impl Iterator<Item = Bytes>) {
        debug_assert!(self.open.is_none());
        let start = begin(&mut self.out, &mut self.encoder, len);
        self.encoder.feed(&mut self.out, &self.head);
        self.spent += self.head.len();
        self.rest.extend(rest);
        self.open = Some(start);
    }

    fn advance(&mut self, start: usize) {
        while self.spent < E::SLICE
            && let Some(piece) = self.rest.front_mut()
        {
            let fed = piece.len().min(E::SLICE - self.spent);
            self.encoder.feed(&mut self.out, &piece[..fed]);
            piece.advance(fed);
            self.spent += fed;
            if piece.is_empty() {
                self.rest.pop_front();
            }
        }
        if self.rest.is_empty() {
            self.close(start);
        }
    }

    fn close(&mut self, start: usize) {
        end(&mut self.out, &mut self.encoder, start);
        self.open = None;
        while let Some(message) = self.later.pop_front() {
            self.push_message(&message);
        }
    }
}

impl<E: Encoder> Framing for Compressed<E> {
    fn push(&mut self, head: impl Head, body: impl Pieces) {
        self.head.clear();
        head.put(&mut self.head);
        let len = self.head.len() + body.len();
        match is_sliced::<E>(len).then(|| body.shared()).flatten() {
            Some(rest) => self.open(len, rest),
            None => {
                self.spent += len;
                let pieces = iter::once(&self.head[..]).chain(body.copied());
                write(&mut self.out, &mut self.encoder, len, pieces);
            }
        }
    }

    fn push_message(&mut self, message: &[u8]) {
        if self.open.is_some() {
            self.later.push_back(Bytes::copy_from_slice(message));
            return;
        }
        let len = message.len();
        self.spent += len;
        write(&mut self.out, &mut self.encoder, len, iter::once(message));
    }

    fn is_ready(&self) -> bool {
        self.open.is_some() || self.spent >= E::SLICE || self.out.len() >= FLUSH_LEN
    }

    fn take(&mut self) -> Option<Bytes> {
        self.spent = 0;
        let complete = self.open.unwrap_or(self.out.len());
        if complete == 0 {
            return None;
        }
        let chunk = self.out.split_to(complete).freeze();
        match &mut self.open {
            Some(start) => *start = 0,
            None if self.out.capacity() > RETAINED => self.out = BytesMut::new(),
            None => {}
        }
        Some(chunk)
    }

    fn poll_take(&mut self, cx: &Context<'_>) -> Poll<Option<Bytes>> {
        if let Some(start) = self.open {
            self.advance(start);
        }
        match (self.take(), self.open) {
            (None, Some(_)) => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            (taken, _) => Poll::Ready(taken),
        }
    }
}

pub struct Gzip {
    deflate: Compress,
    crc: Crc,
}

impl Default for Gzip {
    fn default() -> Self {
        Self {
            deflate: Compress::new(Compression::new(GZIP_LEVEL), false),
            crc: Crc::new(),
        }
    }
}

impl Gzip {
    #[inline]
    fn step(&mut self, out: &mut BytesMut, input: &[u8], flush: FlushCompress) -> (usize, Status) {
        make_room(out);
        let (read, wrote) = (self.deflate.total_in(), self.deflate.total_out());
        let spare = out.spare_capacity_mut();
        let window = spare.len().min(input.len() + GROWTH);
        let status = self
            .deflate
            .compress_uninit(input, &mut spare[..window], flush)
            .expect(ENCODER_FAILED);
        let wrote = (self.deflate.total_out() - wrote) as usize;
        // SAFETY: deflate initialized the `wrote` spare bytes it counted in total_out
        unsafe { out.advance_mut(wrote) };
        ((self.deflate.total_in() - read) as usize, status)
    }
}

impl Encoder for Gzip {
    const SLICE: usize = GZIP_SLICE;

    #[inline]
    fn begin(&mut self, out: &mut BytesMut, _: usize) {
        self.deflate.reset();
        self.crc.reset();
        out.put_slice(&GZIP_HEADER);
    }

    #[inline]
    fn feed(&mut self, out: &mut BytesMut, mut piece: &[u8]) {
        self.crc.update(piece);
        while !piece.is_empty() {
            let (read, _) = self.step(out, piece, FlushCompress::None);
            piece = &piece[read..];
        }
    }

    #[inline]
    fn finish(&mut self, out: &mut BytesMut) {
        while self.step(out, &[], FlushCompress::Finish).1 != Status::StreamEnd {}
        out.put_u32_le(self.crc.sum());
        out.put_u32_le(self.crc.amount());
    }
}

pub struct Zstd(CCtx<'static>);

impl Default for Zstd {
    fn default() -> Self {
        let mut context = CCtx::create();
        context
            .set_parameter(CParameter::CompressionLevel(
                zstd::DEFAULT_COMPRESSION_LEVEL,
            ))
            .expect(ENCODER_FAILED);
        Self(context)
    }
}

struct Tail<'a>(&'a mut BytesMut);

// SAFETY: as Vec<u8>: the pointer and capacity describe one allocation and filled_until only grows into bytes zstd wrote
unsafe impl WriteBuf for Tail<'_> {
    fn as_slice(&self) -> &[u8] {
        self.0
    }

    fn capacity(&self) -> usize {
        self.0.capacity()
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        self.0.as_mut_ptr()
    }

    unsafe fn filled_until(&mut self, n: usize) {
        // SAFETY: the caller initialized the first n bytes, which are within capacity
        unsafe { self.0.set_len(n) }
    }
}

impl Encoder for Zstd {
    const SLICE: usize = ZSTD_SLICE;

    #[inline]
    fn begin(&mut self, _: &mut BytesMut, len: usize) {
        self.0
            .set_pledged_src_size(Some(len as u64))
            .expect(ENCODER_FAILED);
    }

    #[inline]
    fn feed(&mut self, out: &mut BytesMut, piece: &[u8]) {
        let mut input = InBuffer::around(piece);
        while input.pos() < piece.len() {
            make_room(out);
            let pos = out.len();
            let mut tail = Tail(out);
            let mut output = OutBuffer::around_pos(&mut tail, pos);
            self.0
                .compress_stream(&mut output, &mut input)
                .expect(ENCODER_FAILED);
        }
    }

    #[inline]
    fn finish(&mut self, out: &mut BytesMut) {
        loop {
            make_room(out);
            let pos = out.len();
            let mut tail = Tail(out);
            let mut output = OutBuffer::around_pos(&mut tail, pos);
            if self.0.end_stream(&mut output).expect(ENCODER_FAILED) == 0 {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::frames::{
            Frames,
            tests::{payload, sample},
        },
        flate2::{read::GzDecoder, write::GzEncoder},
        std::{
            io::{Read, Write},
            ops::Range,
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering::Relaxed},
            },
            task::{Wake, Waker},
        },
    };

    const MESSAGES: usize = 64;
    const LARGE: usize = 1 << 20;
    const SMALL: usize = 300;
    const PONG: &[u8] = b"pong";
    const NAME: &[u8] = b"name";
    const SPREAD: [Range<usize>; 3] = [0..100, 1_000..LARGE / 2, LARGE / 2..LARGE - 7];

    struct Spread<'b>(&'b Bytes);

    impl Pieces for Spread<'_> {
        fn len(&self) -> usize {
            SPREAD.iter().map(ExactSizeIterator::len).sum()
        }

        fn copied(&self) -> impl Iterator<Item = &[u8]> {
            SPREAD.iter().map(|range| &self.0[range.clone()])
        }

        fn shared(&self) -> Option<impl Iterator<Item = Bytes>> {
            Some(SPREAD.iter().map(|range| self.0.slice(range.clone())))
        }
    }

    #[derive(Default)]
    struct Wakes(AtomicUsize);

    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    struct Drained {
        sent: Vec<u8>,
        polls: usize,
        pending: usize,
        wakes: usize,
    }

    fn drain<F: Framing>(frames: &mut F) -> Drained {
        let wakes = Arc::new(Wakes::default());
        let waker = Waker::from(Arc::clone(&wakes));
        let cx = Context::from_waker(&waker);
        let (mut sent, mut polls, mut pending) = (Vec::new(), 0, 0);
        loop {
            polls += 1;
            match frames.poll_take(&cx) {
                Poll::Ready(Some(chunk)) => sent.extend_from_slice(&chunk),
                Poll::Ready(None) => break,
                Poll::Pending => pending += 1,
            }
        }
        Drained {
            sent,
            polls,
            pending,
            wakes: wakes.0.load(Relaxed),
        }
    }

    fn whole<F: Framing>(frames: &mut F, message: &Bytes) {
        frames.push(NAME, payload(message));
    }

    fn spread<F: Framing>(frames: &mut F, message: &Bytes) {
        frames.push(NAME, Spread(message));
    }

    fn plain(push: fn(&mut Frames, &Bytes), message: &Bytes) -> Vec<u8> {
        let mut frames = Frames::default();
        push(&mut frames, message);
        drain(&mut frames).sent[FRAME_HEADER_LEN..].to_vec()
    }

    fn messages(chunk: &Bytes) -> Vec<&[u8]> {
        let mut rest = &chunk[..];
        let mut messages = Vec::new();
        while !rest.is_empty() {
            assert_eq!(rest[0], COMPRESSED);
            let len = u32::from_be_bytes(rest[1..FRAME_HEADER_LEN].try_into().unwrap()) as usize;
            messages.push(&rest[FRAME_HEADER_LEN..FRAME_HEADER_LEN + len]);
            rest = &rest[FRAME_HEADER_LEN + len..];
        }
        messages
    }

    fn tonic_gzip(plain: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::new(GZIP_LEVEL));
        encoder.write_all(plain).unwrap();
        encoder.finish().unwrap()
    }

    #[test]
    fn gzip_messages_are_the_bytes_tonic_sends() {
        let mut frames = Compressed::<Gzip>::default();
        let inputs = [sample(0), sample(5), sample(70_000), sample(300)];

        inputs.iter().for_each(|input| frames.push_message(input));

        let chunk = frames.take().unwrap();
        let sent = messages(&chunk);
        assert_eq!(sent.len(), inputs.len());
        for (message, input) in sent.into_iter().zip(&inputs) {
            assert_eq!(message, &tonic_gzip(input)[..]);
            let mut plain = Vec::new();
            GzDecoder::new(message).read_to_end(&mut plain).unwrap();
            assert_eq!(&plain, input);
        }
    }

    #[test]
    fn zstd_messages_are_independent_frames() {
        let mut frames = Compressed::<Zstd>::default();
        let inputs = [sample(0), sample(5), sample(300_000), sample(300)];

        inputs.iter().for_each(|input| frames.push_message(input));

        let chunk = frames.take().unwrap();
        let sent = messages(&chunk);
        assert_eq!(sent.len(), inputs.len());
        for (message, input) in sent.into_iter().zip(&inputs) {
            assert_eq!(&zstd::decode_all(message).unwrap(), input);
        }
    }

    #[test]
    fn the_output_buffer_is_reused_once_the_previous_chunk_is_released() {
        let mut frames = Compressed::<Zstd>::default();
        let input = sample(FLUSH_LEN);
        frames.push_message(&input);
        let first = frames.take().unwrap().as_ptr();

        for _ in 0..MESSAGES {
            frames.push_message(&input);
            assert_eq!(frames.take().unwrap().as_ptr(), first);
        }
    }

    #[test]
    fn a_large_message_does_not_keep_its_buffer_once_taken() {
        let mut frames = Compressed::<Gzip>::default();
        frames.push_message(&sample(RETAINED * 8));

        assert!(frames.out.capacity() > RETAINED);

        let _chunk = frames.take().unwrap();

        assert!(frames.out.capacity() <= RETAINED);
    }

    fn compressed_in_polls<E: Encoder>(
        compressed: fn(&mut Compressed<E>, &Bytes),
        identity: fn(&mut Frames, &Bytes),
    ) -> (Vec<u8>, Vec<u8>) {
        let message = sample(LARGE);
        let mut frames = Compressed::<E>::default();
        frames.push_message(&sample(SMALL));
        compressed(&mut frames, &message);

        let drained = drain(&mut frames);

        let plain = plain(identity, &message);
        let consuming = drained.polls - 1;
        assert!(consuming >= (SMALL + plain.len()).div_ceil(E::SLICE));
        assert!(drained.pending > 0);
        assert_eq!(drained.wakes, drained.pending);
        let sent = Bytes::from(drained.sent);
        let messages = messages(&sent);
        assert_eq!(messages.len(), 2);
        (plain, messages[1].to_vec())
    }

    #[test]
    fn gzip_compresses_a_large_message_across_polls_into_the_bytes_tonic_sends() {
        for (plain, sent) in [
            compressed_in_polls::<Gzip>(whole, whole),
            compressed_in_polls::<Gzip>(spread, spread),
        ] {
            assert_eq!(sent, tonic_gzip(&plain));
        }
    }

    #[test]
    fn zstd_compresses_a_large_message_across_polls_into_one_decodable_frame() {
        for (plain, sent) in [
            compressed_in_polls::<Zstd>(whole, whole),
            compressed_in_polls::<Zstd>(spread, spread),
        ] {
            assert_eq!(zstd::decode_all(&sent[..]).unwrap(), plain);
        }
    }

    fn poll_once<F: Framing>(frames: &mut F) -> Poll<Option<Bytes>> {
        frames.poll_take(&Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_pong_answered_while_a_large_message_is_compressed_follows_it() {
        let message = sample(LARGE);
        let mut frames = Compressed::<Zstd>::default();
        whole(&mut frames, &message);
        assert!(poll_once(&mut frames).is_pending());

        frames.push_message(PONG);

        let sent = Bytes::from(drain(&mut frames).sent);
        let messages = messages(&sent);
        assert_eq!(messages.len(), 2);
        assert_eq!(
            zstd::decode_all(messages[0]).unwrap(),
            plain(whole, &message)
        );
        assert_eq!(zstd::decode_all(messages[1]).unwrap(), PONG);
    }

    #[test]
    fn a_stream_dropped_mid_message_releases_the_payload() {
        let message = sample(LARGE);
        let mut frames = Compressed::<Gzip>::default();
        whole(&mut frames, &message);
        assert!(poll_once(&mut frames).is_pending());
        assert!(!message.is_unique());

        drop(frames);

        assert!(message.is_unique());
    }

    #[test]
    fn a_finished_large_message_leaves_no_payload_reference_and_no_large_buffer() {
        let message = sample(LARGE);
        let mut frames = Compressed::<Gzip>::default();
        whole(&mut frames, &message);

        drain(&mut frames);

        assert!(message.is_unique());
        assert!(frames.out.capacity() <= RETAINED);
        assert!(frames.open.is_none() && frames.rest.is_empty());
    }

    fn headers(accept: &'static str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(GRPC_ACCEPT_ENCODING, HeaderValue::from_static(accept));
        headers
    }

    #[test]
    fn the_client_order_decides_and_unknown_names_are_skipped() {
        for (accept, chosen) in [
            ("gzip,zstd,identity", Some(Encoding::Gzip)),
            ("zstd,gzip", Some(Encoding::Zstd)),
            (" br , zstd", Some(Encoding::Zstd)),
            ("deflate,gzip", Some(Encoding::Gzip)),
            ("identity", None),
            ("GZIP", None),
            ("br", None),
        ] {
            assert_eq!(negotiate(&headers(accept)), chosen, "{accept}");
        }
        assert_eq!(negotiate(&HeaderMap::new()), None);
    }
}
