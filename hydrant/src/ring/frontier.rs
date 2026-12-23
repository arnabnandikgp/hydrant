#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Reading {
    stamp: u64,
    step: u64,
    lane: usize,
}

impl Reading {
    pub(super) fn lane(&self) -> usize {
        self.lane
    }

    pub(super) fn is_tied_with(&self, other: &Self) -> bool {
        self.stamp == other.stamp
    }
}

#[derive(Clone, Copy, Default)]
struct Mark {
    last_stamp: Option<u64>,
    drained_at: u64,
}

pub(super) struct Frontier {
    marks: Vec<Mark>,
    step: u64,
    all_drained_at: u64,
}

impl Frontier {
    pub(super) fn new(lanes: usize) -> Self {
        Self {
            marks: vec![Mark::default(); lanes],
            step: 0,
            all_drained_at: 0,
        }
    }

    #[inline]
    pub(super) fn receive(&mut self, lane: usize, stamp: Option<u64>) -> Reading {
        self.step += 1;
        let mark = self.mark(lane);
        mark.last_stamp = mark.last_stamp.max(stamp);
        Reading {
            stamp: stamp.unwrap_or_default(),
            step: self.step,
            lane,
        }
    }

    #[inline]
    pub(super) fn empty(&mut self) {
        self.all_drained_at = self.step;
    }

    #[inline]
    pub(super) fn drained(&mut self, lane: usize) {
        self.mark(lane).drained_at = self.step;
    }

    #[inline]
    fn blocks(&self, reading: Reading, lane: usize) -> bool {
        let mark = self.marks.get(lane).copied().unwrap_or_default();
        lane != reading.lane
            && self.all_drained_at < reading.step
            && mark.drained_at < reading.step
            && !mark.last_stamp.is_some_and(|stamp| stamp > reading.stamp)
    }

    #[inline]
    pub(super) fn blocker(&self, reading: Reading, from: usize) -> Option<usize> {
        (from..self.marks.len()).find(|lane| self.blocks(reading, *lane))
    }

    /// Marks as drained each lane from `from` on that blocks `reading` and that `is_drained` finds drained now, and returns the first that it does not, which still blocks the reading.
    #[inline]
    pub(super) fn settle(
        &mut self,
        reading: Reading,
        from: usize,
        mut is_drained: impl FnMut(usize) -> bool,
    ) -> Option<usize> {
        let step = self.step;
        for lane in from..self.marks.len() {
            if !self.blocks(reading, lane) {
                continue;
            }
            if !is_drained(lane) {
                return Some(lane);
            }
            self.marks[lane].drained_at = step;
        }
        None
    }

    #[inline]
    fn mark(&mut self, lane: usize) -> &mut Mark {
        if self.marks.len() <= lane {
            self.grow(lane);
        }
        &mut self.marks[lane]
    }

    // a lane past the count the frontier was made for is met once, and its growth is kept out of the loop that marks every lane of every update
    #[cold]
    #[inline(never)]
    fn grow(&mut self, lane: usize) {
        self.marks.resize(lane + 1, Mark::default());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(frontier: &mut Frontier, lanes: &[usize]) {
        for lane in lanes {
            frontier.drained(*lane);
        }
    }

    impl Frontier {
        fn is_clear_of(&self, reading: Reading) -> bool {
            self.blocker(reading, 0).is_none()
        }
    }

    #[test]
    fn a_lane_observed_drained_after_the_reading_clears_it() {
        let mut frontier = Frontier::new(3);
        let held = frontier.receive(0, Some(10));
        assert!(!frontier.is_clear_of(held));
        drain(&mut frontier, &[1]);
        assert!(!frontier.is_clear_of(held));
        drain(&mut frontier, &[2]);
        assert!(frontier.is_clear_of(held));
    }

    #[test]
    fn settling_marks_the_drained_lanes_up_to_the_first_that_is_not_and_goes_on_from_it() {
        let mut frontier = Frontier::new(5);
        let held = frontier.receive(1, Some(10));
        let asked = std::cell::RefCell::new(Vec::new());
        let drained_but = |busy: usize| {
            let asked = &asked;
            move |lane: usize| {
                asked.borrow_mut().push(lane);
                lane != busy
            }
        };

        assert_eq!(frontier.settle(held, 0, drained_but(3)), Some(3));
        assert_eq!(asked.take(), [0, 2, 3]);
        assert_eq!(frontier.blocker(held, 0), Some(3));

        assert_eq!(frontier.settle(held, 3, drained_but(usize::MAX)), None);
        assert_eq!(asked.take(), [3, 4]);
        assert!(frontier.is_clear_of(held));
    }

    #[test]
    fn an_observation_made_before_the_reading_proves_nothing_about_it() {
        let mut frontier = Frontier::new(2);
        drain(&mut frontier, &[1]);
        let reading = frontier.receive(0, Some(5));
        assert!(!frontier.is_clear_of(reading));
        drain(&mut frontier, &[1]);
        assert!(frontier.is_clear_of(reading));
    }

    #[test]
    fn the_lane_of_the_reading_never_blocks_it() {
        let mut frontier = Frontier::new(4);
        let reading = frontier.receive(2, Some(5));
        assert!(!frontier.blocks(reading, 2));
        assert!(frontier.blocks(reading, 3));
    }

    #[test]
    fn a_lane_stamped_beyond_the_reading_needs_no_drain_but_a_tie_does() {
        let mut frontier = Frontier::new(2);
        let reading = frontier.receive(0, Some(10));
        frontier.receive(1, Some(10));
        assert!(!frontier.is_clear_of(reading));
        frontier.receive(1, Some(11));
        assert!(frontier.is_clear_of(reading));
    }

    #[test]
    fn an_empty_result_clears_every_earlier_reading_only() {
        let mut frontier = Frontier::new(64);
        let before = frontier.receive(9, Some(1));
        frontier.empty();
        let after = frontier.receive(9, Some(2));
        assert!(frontier.is_clear_of(before));
        assert!(!frontier.is_clear_of(after));
    }

    #[test]
    fn a_capture_needs_no_lane_count() {
        let mut frontier = Frontier::new(0);
        let reading = frontier.receive(2, Some(1));
        frontier.receive(5, Some(2));
        assert!(!frontier.is_clear_of(reading));
        drain(&mut frontier, &[0, 1, 3, 4]);
        assert!(frontier.is_clear_of(reading));
    }
}
