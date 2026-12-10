use super::frame::{LINE, event_body, frame_bytes};

const MIN_RING_FRAMES: usize = 2;
const RING_FLOOR: usize = 1 << 20;
const BATCH_BYTES: usize = 256 << 10;
const LARGEST_RECORDED_PAYLOAD: usize = u32::MAX as usize;
const LARGEST_RING: usize = smallest_ring(frame_bytes(LARGEST_RECORDED_PAYLOAD + LINE));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Shape {
    capacity: usize,
    largest_frame: usize,
}

impl Shape {
    pub fn offered<M>(largest_payload: usize) -> Self {
        let largest_frame = frame_bytes(event_body::<M>(largest_payload));
        Self {
            capacity: smallest_ring(largest_frame).max(RING_FLOOR),
            largest_frame,
        }
    }

    pub fn new(capacity: usize, largest_frame: usize) -> Option<Self> {
        let framed = largest_frame >= LINE && largest_frame.is_multiple_of(LINE);
        let bounded = smallest_ring(largest_frame)..=LARGEST_RING;
        let roomy = framed && capacity.is_power_of_two() && bounded.contains(&capacity);
        roomy.then_some(Self {
            capacity,
            largest_frame,
        })
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn largest_frame(&self) -> usize {
        self.largest_frame
    }

    pub(super) fn slab_bytes(&self) -> usize {
        self.largest_frame + LINE + BATCH_BYTES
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
    fn a_ring_above_the_largest_or_too_small_for_its_frame_is_refused() {
        assert_eq!(Shape::new(2 * LARGEST_RING, LINE), None);
        assert_eq!(Shape::new(LARGEST_RING, LARGEST_RING), None);
    }
}
