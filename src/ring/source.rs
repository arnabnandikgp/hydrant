use {
    super::{Assembled, ConnectError, Lanes, Reader, RingDirs, Step, StreamWatcher, Watch},
    crate::{
        journal::{Ended, Meta, Writer},
        pump::{Polled, Source, SourceState, SourceStats},
    },
    agave_event_system::stream_name::StreamName,
    std::time::Instant,
};

/// A ring's reader as a pump source drives it. [`Reader`] is the one for a live ring, and [`live_with`] takes any other, such as one that replays a capture.
pub trait Ring: Send + 'static {
    /// The metadata of the records the reader writes.
    type Meta: Meta;
    /// The largest room the ring's reader drafts in its writer.
    const LARGEST_DRAFT: usize;

    /// As [`Source::poll`].
    fn poll(&mut self, writer: &mut Writer<Self::Meta>) -> Polled;
    /// As [`Source::finish`].
    fn finish(&mut self, writer: &mut Writer<Self::Meta>);
    /// As [`Source::state`].
    fn state(&self) -> SourceState;
    /// As [`Source::stats`].
    fn stats(&self) -> SourceStats;
}

impl<E: Assembled> Ring for Reader<E>
where
    E::Header: Send,
{
    type Meta = E::Meta;
    const LARGEST_DRAFT: usize = Lanes::<E>::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<E::Meta>) -> Polled {
        Reader::poll(self, writer).commit(writer)
    }

    fn finish(&mut self, writer: &mut Writer<E::Meta>) {
        self.flush(writer, Step::commit);
    }

    fn state(&self) -> SourceState {
        Reader::state(self)
    }

    fn stats(&self) -> SourceStats {
        Reader::stats(self)
    }
}

pub trait Publication: Send + 'static {
    fn observe(&mut self) -> Watch;
    fn wait(&mut self) -> Watch;
}

impl Publication for StreamWatcher {
    fn observe(&mut self) -> Watch {
        StreamWatcher::observe(self, Instant::now())
    }

    fn wait(&mut self) -> Watch {
        StreamWatcher::wait(self)
    }
}

enum Attachment<R> {
    Waiting,
    Attached(R),
    Unusable,
}

pub struct RingSource<R, C, P> {
    connect: C,
    publication: P,
    attachment: Attachment<R>,
    watch: Watch,
}

/// A pump source over the live ring of `E`. It attaches when the stream is published, waits while it is not, and attaches again when the publisher creates the stream anew.
///
/// # Errors
///
/// A [`ConnectError`] other than `NotPublished`, when the stream is there and cannot be attached to. The same failure later, on a stream created anew, is written to standard error and ends the source.
pub fn live<E: Assembled>(dirs: RingDirs) -> Result<impl Source<Meta = E::Meta>, ConnectError>
where
    E::Header: Send,
{
    live_with(dirs, E::STREAM, |dirs| Reader::<E>::connect(dirs.clone()))
}

/// As [`live`], with the caller's `connect`, called each time the stream named `stream` is seen to be published.
///
/// # Errors
///
/// As `live`.
pub fn live_with<R: Ring>(
    dirs: RingDirs,
    stream: StreamName,
    mut connect: impl FnMut(&RingDirs) -> Result<R, ConnectError> + Send + 'static,
) -> Result<impl Source<Meta = R::Meta>, ConnectError> {
    let watcher = StreamWatcher::new(dirs.events(), stream.as_str());
    RingSource::new(move || connect(&dirs), watcher)
}

impl<R: Ring, C: FnMut() -> Result<R, ConnectError>, P: Publication> RingSource<R, C, P> {
    pub fn new(connect: C, mut publication: P) -> Result<Self, ConnectError> {
        let watch = publication.observe();
        let mut source = Self {
            connect,
            publication,
            attachment: Attachment::Waiting,
            watch,
        };
        source.attach()?;
        Ok(source)
    }

    fn attach(&mut self) -> Result<(), ConnectError> {
        match (self.connect)() {
            Ok(ring) => self.attachment = Attachment::Attached(ring),
            Err(ConnectError::NotPublished) => self.attachment = Attachment::Waiting,
            Err(fatal) => return Err(fatal),
        }
        Ok(())
    }

    fn follow(&mut self, watch: Watch) {
        self.watch = watch;
        if watch.state == SourceState::Live
            && let Err(fatal) = self.attach()
        {
            eprintln!("error: {fatal}");
            self.attachment = Attachment::Unusable;
        }
    }
}

impl<R: Ring, C: FnMut() -> Result<R, ConnectError> + Send + 'static, P: Publication> Source
    for RingSource<R, C, P>
{
    type Meta = R::Meta;
    const LARGEST_DRAFT: usize = R::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<R::Meta>) -> Polled {
        match &mut self.attachment {
            Attachment::Waiting => {
                let watch = self.publication.observe();
                self.follow(watch);
                Polled::Empty
            }
            Attachment::Unusable => Polled::End,
            Attachment::Attached(ring) => ring.poll(writer),
        }
    }

    fn finish(&mut self, writer: &mut Writer<R::Meta>) {
        if let Attachment::Attached(ring) = &mut self.attachment {
            ring.finish(writer);
        }
    }

    fn ended(&self) -> Ended {
        Ended::Shutdown
    }

    fn idle(&mut self) {
        if matches!(self.attachment, Attachment::Waiting) && self.watch.state != SourceState::Live {
            self.watch = self.publication.wait();
        }
    }

    fn state(&self) -> SourceState {
        match &self.attachment {
            Attachment::Attached(ring) => ring.state(),
            Attachment::Waiting => self.watch.state,
            Attachment::Unusable => SourceState::Absent,
        }
    }

    fn stats(&self) -> SourceStats {
        match &self.attachment {
            Attachment::Attached(ring) => ring.stats(),
            _ => SourceStats::default(),
        }
    }
}

#[cfg(test)]
mod tests;
