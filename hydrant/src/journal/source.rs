use {
    super::{Copied, Follower, Incomplete, Next, Parked, Plain, follower::Transport},
    std::ops::Range,
};

/// Where a [`Subscriber`](crate::Subscriber) takes its records from: a [`Follower`] of a shared journal, or the reader of another transport that gives the same answers.
pub trait Source<M: Plain> {
    /// It never blocks: `Idle` means nothing is ready yet.
    fn next(&mut self) -> Next<'_, M>;

    /// Copies the range of the payload of the event `next` returned last into `out`, which is as long as the range.
    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied;

    /// As `copy`, into a vector that takes the length of the range on `Whole`. Any other answer leaves the vector's contents unspecified, so read it only after `Whole`.
    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied;

    /// The range of the payload of the event `next` returned last, untouched until the following `next`, or `None` when the source cannot lend it.
    fn lend(&self, _range: Range<usize>) -> Option<&[u8]> {
        None
    }

    /// It gives the core up until something may be ready, for a bounded time. `Woken` means only that it is worth calling `next` again, which may still answer `Idle`.
    fn park(&mut self) -> Parked;

    /// Events below the slot may still follow; on `Incomplete` the source reads on without the replay.
    fn seek(&mut self, slot: u64) -> Result<(), Incomplete>;
}

impl<M: Plain, T: Transport> Source<M> for Follower<M, T> {
    fn next(&mut self) -> Next<'_, M> {
        Follower::next(self)
    }

    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        Follower::copy(self, range, out)
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        Follower::copy_into(self, range, out)
    }

    fn park(&mut self) -> Parked {
        Follower::park(self)
    }

    fn seek(&mut self, slot: u64) -> Result<(), Incomplete> {
        Follower::seek(self, slot)
    }
}
