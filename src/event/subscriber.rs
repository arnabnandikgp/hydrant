use {
    super::{Event, Received},
    crate::journal::{AttachError, Copied, Follower, Next, Plain, Source},
    std::{marker::PhantomData, path::Path},
};

pub struct Subscriber<E: Event + Plain, S: Source<E> = Follower<E>> {
    source: S,
    payload: Vec<u8>,
    event: PhantomData<fn() -> E>,
}

impl<E: Event + Plain> Subscriber<E> {
    pub fn attach(dir: &Path) -> Result<Self, AttachError> {
        Follower::attach(dir, E::SCHEMA).map(Self::over)
    }

    /// It blocks the calling thread until a daemon serves.
    pub fn attach_when_serving(dir: &Path) -> Result<Self, AttachError> {
        Follower::attach_when_serving(dir, E::SCHEMA).map(Self::over)
    }
}

impl<E: Event + Plain, S: Source<E>> Subscriber<E, S> {
    pub fn over(source: S) -> Self {
        Self {
            source,
            payload: Vec::new(),
            event: PhantomData,
        }
    }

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
