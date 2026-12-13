use super::frame::{LINE, event_body, frame_bytes};

const MIN_RING_FRAMES: usize = 2;
const RING_FLOOR: usize = 1 << 20;
const LARGEST_RECORDED_PAYLOAD: usize = u32::MAX as usize;
const LARGEST_RING: usize = smallest_ring(frame_bytes(LARGEST_RECORDED_PAYLOAD + LINE));

/// The shape of a reader's ring: its capacity and the longest frame it carries. The exporter offers one in the handshake, and the reader accepts it only through [`Shape::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    capacity: usize,
    largest_frame: usize,
}

impl Shape {
    /// The shape an exporter offers for a journal whose largest payload is `largest_payload` bytes under metadata `M`: the smallest power of two that holds two of the longest frames, and at least 1 MiB. A journal records payloads of at most `u32::MAX` bytes.
    pub fn offered<M>(largest_payload: usize) -> Self {
        let largest_frame = frame_bytes(event_body::<M>(largest_payload));
        Self {
            capacity: smallest_ring(largest_frame).max(RING_FLOOR),
            largest_frame,
        }
    }

    /// A shape a peer sent, or `None` unless `largest_frame` is a positive multiple of [`LINE`](super::LINE) and `capacity` is a power of two that holds at least two such frames and is no larger than the ring offered for the largest payload a journal records.
    pub fn new(capacity: usize, largest_frame: usize) -> Option<Self> {
        let framed = largest_frame >= LINE && largest_frame.is_multiple_of(LINE);
        let bounded = smallest_ring(largest_frame)..=LARGEST_RING;
        let roomy = framed && capacity.is_power_of_two() && bounded.contains(&capacity);
        roomy.then_some(Self {
            capacity,
            largest_frame,
        })
    }

    /// The size of the ring in bytes, a power of two.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The longest frame the ring carries in bytes, a multiple of [`LINE`](super::LINE).
    pub fn largest_frame(&self) -> usize {
        self.largest_frame
    }
}

const fn smallest_ring(largest_frame: usize) -> usize {
    match MIN_RING_FRAMES
        .saturating_mul(largest_frame)
        .checked_next_power_of_two()
    {
        Some(ring) => ring,
        None => usize::MAX,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_largest_payload_a_journal_records_is_offered_a_ring_the_reader_accepts() {
        let offered = Shape::offered::<[u8; 128]>(LARGEST_RECORDED_PAYLOAD);

        assert_eq!(offered.capacity(), LARGEST_RING);
        assert_eq!(
            Shape::new(offered.capacity(), offered.largest_frame()),
            Some(offered)
        );
    }

    #[test]
    fn a_journal_whose_largest_slot_is_sixteen_mib_is_offered_a_ring_of_sixty_four_mib() {
        let offered = Shape::offered::<[u8; 128]>(16 << 20);

        assert_eq!(offered.capacity(), 64 << 20);
        assert!(offered.largest_frame() > 16 << 20);
    }

    #[test]
    fn a_ring_above_the_largest_or_too_small_for_its_frame_is_refused() {
        assert_eq!(Shape::new(2 * LARGEST_RING, LINE), None);
        assert_eq!(Shape::new(LARGEST_RING, LARGEST_RING), None);
    }
}
