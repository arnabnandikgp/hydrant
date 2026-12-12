use {
    super::{Event, Received},
    crate::journal::{AttachError, Copied, Follower, Next, Plain, Source},
    std::{marker::PhantomData, path::Path},
};

/// Receives the events of a journal that another process shares, as [`Pumped::shared`](crate::Pumped::shared) does, by mapping it read-only.
///
/// `S` is where the records come from: a [`Follower`] of a journal on this machine by default, or any other [`Source`], such as the reader of a journal carried from another machine by `rdma-hydrant`.
pub struct Subscriber<E: Event + Plain, S: Source<E> = Follower<E>> {
    source: S,
    payload: Vec<u8>,
    event: PhantomData<fn() -> E>,
}

impl<E: Event + Plain> Subscriber<E> {
    /// Attaches to the journal shared in `dir`, at its head: events published before the attach are not received.
    ///
    /// # Errors
    ///
    /// `AttachError::NotServing` when no live process shares a journal there, `AttachError::Mismatch` when the journal is not one of `E`, and `AttachError::Io` otherwise, which off Linux is every attach.
    pub fn attach(dir: &Path) -> Result<Self, AttachError> {
        Follower::attach(dir, E::SCHEMA).map(Self::over)
    }

    /// As [`attach`](Self::attach), but a directory that is not served yet is polled, every 20 ms, until it is.
    ///
    /// It blocks the calling thread until a daemon serves.
    pub fn attach_when_serving(dir: &Path) -> Result<Self, AttachError> {
        Follower::attach_when_serving(dir, E::SCHEMA).map(Self::over)
    }
}

impl<E: Event + Plain, S: Source<E>> Subscriber<E, S> {
    /// A subscriber over a source that is already attached.
    pub fn over(source: S) -> Self {
        Self {
            source,
            payload: Vec::new(),
            event: PhantomData,
        }
    }

    /// The next event, gap or other answer. It never blocks.
    ///
    /// The payload is lent by the source when it can lend, and otherwise copied into a buffer the subscriber keeps. An event whose payload was evicted before it could be copied whole is not returned: the call goes on to what follows, which is the `Lapped` that reports it.
    #[expect(clippy::should_implement_trait, reason = "next borrows the subscriber")]
    pub fn next(&mut self) -> Received<'_, E> {
        loop {
            let (header, len) = match self.source.next() {
                Next::Event(event) => (*event.meta, event.len),
                Next::Gap { cause, resume } => return Received::Gap { cause, resume },
                Next::Lapped { resume } => return Received::Lapped { resume },
                Next::Idle => return Received::Idle,
                Next::Ended(_) | Next::Gone => return Received::Ended,
            };
            if self.source.lend(0..len).is_some() || self.copy(len) {
                return Received::Event {
                    header,
                    payload: self.payload(len),
                };
            }
        }
    }

    /// Gives the core up until the source may have something, for a bounded time: call `next` again and park again on `Idle`.
    pub fn park(&mut self) {
        self.source.park();
    }

    fn copy(&mut self, len: usize) -> bool {
        self.source.copy_into(0..len, &mut self.payload) == Copied::Whole
    }

    fn payload(&self, len: usize) -> &[u8] {
        self.source.lend(0..len).unwrap_or(&self.payload)
    }
}

#[cfg(test)]
mod tests;
