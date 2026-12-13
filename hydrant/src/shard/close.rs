use crate::journal::{Cause, Ended};

/// Why a session ended and where its client resumes.
///
/// A later version may add a field: it is built with `new` and read by field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Close {
    /// Why the session ended.
    pub reason: Reason,
    /// The position to resume from, when one is known. It is never below the journal's replay floor of the moment the close was made, so a session opened from it then is complete.
    ///
    /// It is [`NO_COMPLETE_REPLAY`](crate::journal::NO_COMPLETE_REPLAY) when the floor was, so no replay is complete: a client then opens live, from no position.
    pub resume: Option<u64>,
}

/// Why a session ended.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Reason {
    /// The journal has a gap: events were lost before they reached it.
    Gap(Cause),
    /// The session fell behind the journal: a record it was still owed was evicted.
    Lagged,
    /// The shard itself fell behind the journal and was lapped, so events were not routed.
    Overrun,
    /// The journal cannot replay from the position asked for without missing events.
    Incomplete,
    /// The server is shutting down, or the session's connection is being drained.
    Shutdown,
    /// The journal's source ended.
    SourceExhausted,
}

impl Reason {
    /// A name for each reason, at its [`index`](Self::index), for metric labels.
    pub const NAMES: &'static [&'static str] = &[
        "gap",
        "lagged",
        "overrun",
        "incomplete",
        "shutdown",
        "source_exhausted",
    ];

    /// The index of the reason in [`NAMES`](Self::NAMES).
    pub fn index(self) -> usize {
        match self {
            Self::Gap(_) => 0,
            Self::Lagged => 1,
            Self::Overrun => 2,
            Self::Incomplete => 3,
            Self::Shutdown => 4,
            Self::SourceExhausted => 5,
        }
    }

    fn resumes_from_delivered(self) -> bool {
        matches!(self, Self::Shutdown)
    }

    fn resumes_from_floor(self) -> bool {
        matches!(self, Self::Shutdown | Self::Lagged | Self::Overrun)
    }
}

impl Close {
    /// A close for this reason with this resume.
    pub const fn new(reason: Reason, resume: Option<u64>) -> Self {
        Self { reason, resume }
    }

    pub(crate) fn gap(cause: Cause, resume: u64) -> Self {
        Self::resuming(Reason::Gap(cause), resume)
    }

    pub(crate) fn lagged(resume: Option<u64>) -> Self {
        Self::new(Reason::Lagged, resume)
    }

    pub(crate) fn overrun(resume: Option<u64>) -> Self {
        Self::new(Reason::Overrun, resume)
    }

    pub(crate) fn incomplete(complete_from: Option<u64>) -> Self {
        Self {
            reason: Reason::Incomplete,
            resume: complete_from,
        }
    }

    pub(crate) fn ended(ended: Ended) -> Self {
        let reason = match ended {
            Ended::SourceExhausted => Reason::SourceExhausted,
            Ended::Shutdown => Reason::Shutdown,
        };
        Self {
            reason,
            resume: None,
        }
    }

    pub(crate) fn resolved(
        self,
        delivered_horizon: Option<u64>,
        complete_from: Option<u64>,
    ) -> Self {
        let delivered = delivered_horizon.filter(|_| self.reason.resumes_from_delivered());
        let floor = complete_from.filter(|_| self.reason.resumes_from_floor());
        let named = self.resume.or(delivered).or(floor);
        Self {
            resume: named.map(|slot| slot.max(complete_from.unwrap_or_default())),
            ..self
        }
    }

    fn resuming(reason: Reason, resume: u64) -> Self {
        Self {
            reason,
            resume: Some(resume),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_shutdown_resumes_from_the_last_delivered_horizon_or_else_the_complete_floor() {
        let shutdown = Close::ended(Ended::Shutdown);

        assert_eq!(shutdown.resolved(Some(7), Some(3)).resume, Some(7));
        assert_eq!(shutdown.resolved(None, Some(3)).resume, Some(3));
    }

    #[test]
    fn a_shutdown_after_only_slots_below_the_complete_floor_resumes_from_the_floor() {
        let shutdown = Close::ended(Ended::Shutdown);

        assert_eq!(shutdown.resolved(Some(2), Some(3)).resume, Some(3));
        assert_eq!(shutdown.resolved(Some(3), Some(3)).resume, Some(3));
        assert_eq!(shutdown.resolved(None, None).resume, None);
    }

    #[test]
    fn a_lagged_overrun_or_incomplete_close_named_before_the_floor_rose_resumes_from_the_floor() {
        for close in [
            Close::lagged(Some(4)),
            Close::overrun(Some(4)),
            Close::incomplete(Some(4)),
        ] {
            assert_eq!(close.resolved(Some(9), Some(6)).resume, Some(6));
            assert_eq!(close.resolved(Some(9), Some(2)).resume, Some(4));
        }
        assert_eq!(Close::incomplete(None).resolved(None, None).resume, None);
    }

    #[test]
    fn a_lap_that_named_no_floor_resumes_from_the_floor_of_the_close_and_names_none_without_one() {
        for close in [Close::lagged(None), Close::overrun(None)] {
            assert_eq!(close.resolved(Some(9), Some(6)).resume, Some(6));
            assert_eq!(close.resolved(Some(9), None).resume, None);
        }
    }

    #[test]
    fn an_exhausted_source_has_no_resume_slot() {
        let exhausted = Close::ended(Ended::SourceExhausted);

        assert_eq!(exhausted.resolved(Some(7), Some(3)).resume, None);
    }

    #[test]
    fn a_gap_resumes_from_its_slot_or_the_complete_floor_whichever_is_later() {
        let gap = Close::gap(Cause::Reconnected, 12);

        assert_eq!(gap.resolved(Some(7), Some(3)).resume, Some(12));
        assert_eq!(gap.resolved(Some(7), Some(15)).resume, Some(15));
    }
}
