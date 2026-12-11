use {
    super::cell::Origin,
    crate::journal::{Cause, Lost},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Next {
    nonce: u32,
    seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ledger {
    Unseen,
    Resuming,
    Following(Next),
    /// Followed on a queue that the publisher replaced: the first head read on the next queue reports what the lane published in between as missed before the attach.
    Requeued(Next),
}

impl Ledger {
    pub(super) fn detach(&mut self) {
        match *self {
            Self::Following(_) | Self::Requeued(_) => *self = Self::Resuming,
            Self::Resuming => *self = Self::Unseen,
            Self::Unseen => {}
        }
    }

    /// A lane that goes on in the next queue keeps its count, and one that showed no head in the queue left behind is new to the next.
    pub(super) fn requeue(&mut self) {
        match *self {
            Self::Following(next) | Self::Requeued(next) => *self = Self::Requeued(next),
            Self::Resuming | Self::Unseen => *self = Self::Unseen,
        }
    }

    pub(super) fn observe(&mut self, head: Origin, lane: u32) -> Option<(Cause, Lost)> {
        let events = match *self {
            Self::Following(next) | Self::Requeued(next) if next.nonce == head.nonce => {
                head.seq.saturating_sub(next.seq)
            }
            Self::Resuming => 0,
            _ => head.seq,
        };
        let cause = match self {
            Self::Following(_) => Cause::Dropped { lane, events },
            Self::Unseen | Self::Resuming | Self::Requeued(_) => {
                Cause::MissedBeforeAttach { lane, events }
            }
        };
        *self = Self::Following(Next {
            nonce: head.nonce,
            seq: head.seq.saturating_add(1),
        });
        (events > 0).then_some((cause, Lost::AtMost(head.horizon)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn head(nonce: u32, seq: u64) -> Origin {
        head_at(nonce, seq, 0)
    }

    fn head_at(nonce: u32, seq: u64, horizon: u64) -> Origin {
        Origin {
            nonce,
            seq,
            horizon,
        }
    }

    fn dropped(events: u64) -> Option<(Cause, Lost)> {
        Some((Cause::Dropped { lane: 4, events }, Lost::AtMost(0)))
    }

    fn missed(events: u64) -> Option<(Cause, Lost)> {
        Some((
            Cause::MissedBeforeAttach { lane: 4, events },
            Lost::AtMost(0),
        ))
    }

    #[test]
    fn the_first_head_reports_everything_published_before_the_attach() {
        assert_eq!(Ledger::Unseen.observe(head(1, 0), 4), None);
        assert_eq!(Ledger::Unseen.observe(head(1, 90), 4), missed(90));
    }

    #[test]
    fn a_resumed_lane_starts_at_the_first_head_it_reads_and_reports_later_jumps_exactly() {
        let mut ledger = Ledger::Resuming;
        assert_eq!(ledger.observe(head(1, 179_066), 4), None);
        assert_eq!(ledger.observe(head(1, 179_067), 4), None);
        assert_eq!(ledger.observe(head(1, 179_070), 4), dropped(2));
    }

    #[test]
    fn a_resumed_lane_that_showed_nothing_before_it_was_detached_is_new_at_its_next_head() {
        let mut ledger = Ledger::Resuming;
        ledger.detach();
        assert_eq!(ledger.observe(head(2, 6), 4), missed(6));
    }

    #[test]
    fn a_jump_in_the_sequence_reports_exactly_the_skipped_publishes() {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head(1, 10), 4);
        assert_eq!(ledger.observe(head(1, 11), 4), None);
        assert_eq!(ledger.observe(head(1, 15), 4), dropped(3));
        assert_eq!(ledger.observe(head(1, 16), 4), None);
    }

    #[test]
    fn a_restarted_lane_reports_only_what_the_new_incarnation_published_unseen() {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head(1, 500), 4);
        assert_eq!(ledger.observe(head(2, 0), 4), None);
        assert_eq!(ledger.observe(head(2, 1), 4), None);
        assert_eq!(ledger.observe(head(3, 2), 4), dropped(2));
    }

    #[test]
    fn a_detached_lane_starts_at_the_next_head_it_reads() {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head(1, 10), 4);
        ledger.detach();
        assert_eq!(ledger.observe(head(1, 14), 4), None);
        assert_eq!(ledger.observe(head(1, 15), 4), None);
    }

    #[test]
    fn a_lane_that_goes_on_in_the_next_queue_reports_what_it_published_in_between_as_missed() {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head(1, 10), 4);
        ledger.requeue();
        assert_eq!(ledger.observe(head(1, 14), 4), missed(3));
        assert_eq!(ledger.observe(head(1, 16), 4), dropped(1));

        ledger.requeue();
        ledger.requeue();
        assert_eq!(ledger.observe(head(1, 17), 4), None);
    }

    #[test]
    fn a_new_publisher_on_the_lane_in_the_next_queue_reports_all_it_published_before_the_first_head()
     {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head(1, 10), 4);
        ledger.requeue();
        assert_eq!(ledger.observe(head(2, 3), 4), missed(3));

        ledger.requeue();
        assert_eq!(ledger.observe(head(3, 0), 4), None);
    }

    #[test]
    fn a_lane_that_showed_no_head_in_the_queue_left_behind_is_new_to_the_next() {
        for mut ledger in [Ledger::Unseen, Ledger::Resuming] {
            ledger.requeue();
            assert_eq!(ledger.observe(head(1, 6), 4), missed(6));
        }
    }

    #[test]
    fn a_loss_is_bounded_by_the_horizon_of_the_head_that_revealed_it() {
        let mut ledger = Ledger::Unseen;
        assert_eq!(
            ledger.observe(head_at(1, 5, 70), 4),
            Some((
                Cause::MissedBeforeAttach { lane: 4, events: 5 },
                Lost::AtMost(70)
            ))
        );
        assert_eq!(ledger.observe(head_at(1, 6, 72), 4), None);
        assert_eq!(
            ledger.observe(head_at(1, 9, 75), 4),
            Some((Cause::Dropped { lane: 4, events: 2 }, Lost::AtMost(75)))
        );
    }

    #[test]
    fn a_lost_update_with_a_higher_position_than_the_revealing_head_stays_inside_the_horizon() {
        let mut ledger = Ledger::Unseen;
        ledger.observe(head_at(1, 0, 100), 4);
        let revealed = ledger.observe(head_at(1, 2, 101), 4);
        assert_eq!(revealed.map(|(_, lost)| lost), Some(Lost::AtMost(101)));
    }
}
