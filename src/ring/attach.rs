use {
    super::{
        dirs::RingDirs,
        plan::{ONLY_SUBSCRIBER_SLOT, SUBSCRIBER_SLOTS},
        publishable::Assembled,
        reader_lock::{Inheritance, LockError, ReaderLock},
        watcher::{StreamWatcher, Watch},
    },
    crate::pump::SourceState,
    agave_event_system::subscriber::{
        AvailableStream, StreamExplorer, Subscriber, TryConnectError, TryConnectTypedError,
        TryRecoverTypedError, Typed,
    },
    std::{
        ffi::{OsStr, OsString},
        fmt, io,
        path::{Path, PathBuf},
        time::Instant,
    },
};

const ATTACH_ATTEMPTS: usize = 3;

/// Why a reader could not attach to a stream.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConnectError {
    /// No stream of the name is in the events directory. A source waits for it instead of failing.
    NotPublished,
    /// The stream's one subscriber slot is taken, and not by a hydrant reader that left it: another kind of subscriber is attached.
    SubscriberSlotsExhausted,
    /// The stream's schema is not the one of this reader's event.
    SchemaMismatch,
    /// Another reader of the stream, in this process or another, holds the reader lock.
    ReaderRunning,
    /// The reader lock could not be opened, locked or written.
    Lock(io::Error),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotPublished => out.write_str("the stream is not published"),
            Self::SubscriberSlotsExhausted => out.write_str(
                "all subscriber slots of the stream are taken while this reader holds the reader \
                 lock: another kind of subscriber is attached, which is a configuration error",
            ),
            Self::SchemaMismatch => {
                out.write_str("the stream has a different schema than this reader")
            }
            Self::ReaderRunning => {
                out.write_str("another reader of this stream holds the reader lock")
            }
            Self::Lock(error) => write!(out, "the reader lock cannot be taken: {error}"),
        }
    }
}

impl std::error::Error for ConnectError {}

impl From<LockError> for ConnectError {
    fn from(error: LockError) -> Self {
        match error {
            LockError::Held => Self::ReaderRunning,
            LockError::Io(error) => Self::Lock(error),
        }
    }
}

impl From<TryRecoverTypedError> for ConnectError {
    fn from(error: TryRecoverTypedError) -> Self {
        match error {
            TryRecoverTypedError::Recovery(_) => Self::SubscriberSlotsExhausted,
            TryRecoverTypedError::SchemaMismatch(_) => Self::SchemaMismatch,
        }
    }
}

impl From<TryConnectTypedError> for ConnectError {
    fn from(error: TryConnectTypedError) -> Self {
        match error {
            TryConnectTypedError::Connection(TryConnectError::SubscriberSlotsExhausted) => {
                Self::SubscriberSlotsExhausted
            }
            TryConnectTypedError::SchemaMismatch(_) => Self::SchemaMismatch,
        }
    }
}

#[derive(Default)]
struct Queues {
    attached: Option<OsString>,
}

impl Queues {
    fn is_unattached(&self, watch: Watch, queue: Option<&OsStr>) -> bool {
        watch.state == SourceState::Live
            && queue.is_some_and(|queue| self.attached.as_deref() != Some(queue))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Joined {
    Fresh,
    Recovered,
}

pub(super) struct Attacher {
    events_dir: PathBuf,
    watcher: StreamWatcher,
    lock: ReaderLock,
    queues: Queues,
}

impl Attacher {
    pub(super) fn open(dirs: RingDirs, stream: &str) -> Result<Self, ConnectError> {
        let dirs = dirs.resolved();
        let watcher = StreamWatcher::new(dirs.events(), stream);
        if watcher.watch().state == SourceState::Absent {
            return Err(ConnectError::NotPublished);
        }
        let lock = ReaderLock::acquire(dirs.state(), stream)?;
        Ok(Self {
            events_dir: dirs.events().to_path_buf(),
            watcher,
            lock,
            queues: Queues::default(),
        })
    }

    pub(super) fn watch(&self) -> Watch {
        self.watcher.watch()
    }

    pub(super) fn has_unattached_queue(&mut self, now: Instant) -> bool {
        let watch = self.watcher.observe(now);
        self.queues.is_unattached(watch, self.watcher.queue_name())
    }

    pub(super) fn attach<E: Assembled>(
        &mut self,
    ) -> Result<(Subscriber<Typed<E>>, Joined), ConnectError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let before = self.watcher.refresh();
            let queue = self
                .watcher
                .queue_name()
                .ok_or(ConnectError::NotPublished)?
                .to_owned();
            let published = Published {
                events_dir: &self.events_dir,
                watcher: &self.watcher,
                queue: &queue,
            };
            let Some((subscriber, joined)) = connect::<E>(published, &mut self.lock)? else {
                match attempt == ATTACH_ATTEMPTS {
                    true => return Err(ConnectError::NotPublished),
                    false => continue,
                }
            };
            #[cfg(test)]
            crash_point::stop_after_connect();
            let after = self.watcher.refresh();
            if before.generation == after.generation || attempt == ATTACH_ATTEMPTS {
                self.lock
                    .record_attached(&queue)
                    .map_err(ConnectError::Lock)?;
                self.queues.attached = Some(queue);
                return Ok((subscriber, joined));
            }
        }
    }
}

impl Inheritance {
    fn holds_the_only_slot(self) -> bool {
        matches!(self, Self::Attached | Self::Interrupted)
    }

    fn recovered(self) -> Joined {
        match self {
            Self::Attached => Joined::Recovered,
            Self::Nothing | Self::Interrupted => Joined::Fresh,
        }
    }
}

#[derive(Clone, Copy)]
struct Published<'a> {
    events_dir: &'a Path,
    watcher: &'a StreamWatcher,
    queue: &'a OsStr,
}

impl Published<'_> {
    /// `None` means the stream directory no longer holds the queue: the stream was re-created, and what was opened may be its successor.
    /// A stream directory is never changed after it is made and a queue identifier is drawn at random, so a directory that held the queue before the open and holds it after is the one that was opened.
    fn open<E: Assembled>(self) -> Result<Option<AvailableStream>, ConnectError> {
        let stream = published::<E>(self.events_dir)?;
        Ok(self.watcher.publishes(self.queue).then_some(stream))
    }
}

type Connected<E> = Option<(Subscriber<Typed<E>>, Joined)>;

/// An attach that makes no subscriber leaves the lock as it found it.
/// Its intent says a slot may have been taken, and the next holder recovers the only slot on that word: an intent kept after a join that was refused would hand it the slot of the subscriber that refused this one.
fn connect<E: Assembled>(
    published: Published<'_>,
    lock: &mut ReaderLock,
) -> Result<Connected<E>, ConnectError> {
    let inheritance = lock
        .begin_attach(published.queue)
        .map_err(ConnectError::Lock)?;
    let connected = connect_as::<E>(published, inheritance);
    if !matches!(connected, Ok(Some(_))) {
        lock.abandon_attach().map_err(ConnectError::Lock)?;
    }
    connected
}

fn connect_as<E: Assembled>(
    published: Published<'_>,
    inheritance: Inheritance,
) -> Result<Connected<E>, ConnectError> {
    const { assert!(SUBSCRIBER_SLOTS == 1 && ONLY_SUBSCRIBER_SLOT < SUBSCRIBER_SLOTS) };
    let Some(stream) = published.open::<E>()? else {
        return Ok(None);
    };
    match join::<E>(stream) {
        Err(ConnectError::SubscriberSlotsExhausted) if inheritance.holds_the_only_slot() => {
            let Some(stream) = published.open::<E>()? else {
                return Ok(None);
            };
            Ok(Some((recover::<E>(stream)?, inheritance.recovered())))
        }
        joined => joined.map(|subscriber| Some((subscriber, Joined::Fresh))),
    }
}

pub(super) fn published<E: Assembled>(events_dir: &Path) -> Result<AvailableStream, ConnectError> {
    StreamExplorer::new(events_dir.to_path_buf())
        .available_streams()
        .find(|stream| *stream.stream_name() == E::STREAM)
        .ok_or(ConnectError::NotPublished)
}

fn recover<E: Assembled>(stream: AvailableStream) -> Result<Subscriber<Typed<E>>, ConnectError> {
    // SAFETY: the stream was opened as the queue the reader lock recorded, checked after the open, so the slot is the one the lock speaks for; the held lock proves every earlier reader has exited or forgotten its subscriber without releasing it, and hydrant is the stream's only kind of subscriber, so the only slot, which a join found taken, belongs to no live handle
    Ok(unsafe { stream.try_recover_typed::<E>(ONLY_SUBSCRIBER_SLOT) }?)
}

fn join<E: Assembled>(stream: AvailableStream) -> Result<Subscriber<Typed<E>>, ConnectError> {
    // SAFETY: every publisher of the stream is a `Lane`, whose `publish` sends one update as one batch of at most `MAX_CHUNKS` cells and rejects a larger update before sending
    unsafe { stream.try_connect_typed_retained::<E>(E::MAX_PUBLISH_BATCH) }
        .map_err(ConnectError::from)
}

#[cfg(test)]
pub(super) mod crash_point {
    use std::{fs, thread};

    pub(in crate::ring) const STOP_MARKER: &str = "HYDRANT_TEST_STOP_AFTER_CONNECT";

    pub(super) fn stop_after_connect() {
        if let Some(marker) = std::env::var_os(STOP_MARKER) {
            fs::write(marker, b"connected").unwrap();
            loop {
                thread::park();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUEUE: &str = "queue-1";
    const NEXT: &str = "queue-2";

    fn watch(state: SourceState) -> Watch {
        Watch {
            state,
            generation: 1,
        }
    }

    fn unattached(queues: &Queues, state: SourceState, queue: &str) -> bool {
        queues.is_unattached(watch(state), Some(OsStr::new(queue)))
    }

    #[cfg(target_os = "linux")]
    mod linux {
        use {
            super::*,
            crate::ring::{
                Publishable,
                toy::{ScratchDir, Toy, toy_stream, without_forks},
                watcher::RESCAN_PERIOD,
            },
        };

        const REPLACED: &str = "queue-1";

        fn watcher_of(scratch: &ScratchDir) -> (StreamWatcher, OsString) {
            let watcher = StreamWatcher::new(&scratch.path, Toy::STREAM.as_str());
            let queue = watcher.queue_name().expect("a published queue").to_owned();
            (watcher, queue)
        }

        #[test]
        fn a_stream_is_opened_only_as_the_queue_its_directory_still_holds() {
            let scratch = ScratchDir::new("attach-published");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };

            assert!(published.open::<Toy>().unwrap().is_some());
            let replaced = Published {
                queue: OsStr::new(REPLACED),
                ..published
            };
            assert!(replaced.open::<Toy>().unwrap().is_none());
        }

        #[test]
        fn an_attach_to_a_queue_that_was_replaced_takes_no_slot_of_its_successor() {
            let scratch = ScratchDir::new("attach-replaced");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let dirs = RingDirs::from(&scratch.path);
            without_forks(|| {
                let mut lock = ReaderLock::acquire(dirs.state(), Toy::STREAM.as_str()).unwrap();
                let published = Published {
                    events_dir: &scratch.path,
                    watcher: &watcher,
                    queue: &queue,
                };
                let replaced = Published {
                    queue: OsStr::new(REPLACED),
                    ..published
                };

                assert!(connect::<Toy>(replaced, &mut lock).unwrap().is_none());
                let joined = connect::<Toy>(published, &mut lock).unwrap();
                assert!(matches!(joined, Some((_, Joined::Fresh))));
            });
        }

        fn refused(scratch: &ScratchDir, published: Published<'_>) -> bool {
            let dirs = RingDirs::from(&scratch.path);
            let mut lock = ReaderLock::acquire(dirs.state(), Toy::STREAM.as_str()).unwrap();
            matches!(
                connect::<Toy>(published, &mut lock),
                Err(ConnectError::SubscriberSlotsExhausted)
            )
        }

        #[test]
        fn a_join_refused_by_another_subscriber_leaves_no_intent_that_a_second_connect_recovers_its_slot_on()
         {
            let scratch = ScratchDir::new("attach-refused-twice");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };
            let foreign = join::<Toy>(published.open::<Toy>().unwrap().unwrap()).unwrap();
            without_forks(|| {
                assert!(refused(&scratch, published));
                assert!(refused(&scratch, published));
            });
            assert_eq!(foreign.slot_index(), ONLY_SUBSCRIBER_SLOT);
        }

        #[test]
        fn an_interrupted_attach_is_still_recovered_after_an_attempt_that_made_no_subscriber() {
            let scratch = ScratchDir::new("attach-interrupted-retry");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let dirs = RingDirs::from(&scratch.path);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };
            let replaced = Published {
                queue: OsStr::new(REPLACED),
                ..published
            };
            without_forks(|| {
                let acquire = || ReaderLock::acquire(dirs.state(), Toy::STREAM.as_str()).unwrap();
                let mut interrupted = acquire();
                interrupted.begin_attach(&queue).unwrap();
                std::mem::forget(join::<Toy>(published.open::<Toy>().unwrap().unwrap()).unwrap());
                drop(interrupted);
                let mut lock = acquire();

                assert!(connect::<Toy>(replaced, &mut lock).unwrap().is_none());
                let joined = connect::<Toy>(published, &mut lock).unwrap();
                assert!(matches!(joined, Some((_, Joined::Fresh))));
            });
        }

        #[test]
        fn the_watcher_looks_where_the_directories_resolved_to_when_the_attach_opened() {
            let scratch = ScratchDir::new("attach-resolved");
            let (events, elsewhere) = (scratch.path.join("events"), scratch.path.join("elsewhere"));
            let link = scratch.path.join("link");
            std::os::unix::fs::symlink(&events, &link).unwrap();
            let dirs = RingDirs::from(&link);
            let _stream = toy_stream(&events);
            std::fs::create_dir_all(&elsewhere).unwrap();
            without_forks(|| {
                let mut attacher = Attacher::open(dirs, Toy::STREAM.as_str()).unwrap();
                std::fs::remove_file(&link).unwrap();
                std::os::unix::fs::symlink(&elsewhere, &link).unwrap();

                assert!(attacher.has_unattached_queue(Instant::now() + RESCAN_PERIOD));
                assert!(attacher.attach::<Toy>().is_ok());
            });
        }
    }

    #[test]
    fn a_live_queue_is_wanted_until_it_is_attached_and_a_dead_or_absent_one_never_is() {
        let mut queues = Queues::default();
        assert!(unattached(&queues, SourceState::Live, QUEUE));
        assert!(!unattached(&queues, SourceState::PublisherDead, QUEUE));
        assert!(!queues.is_unattached(watch(SourceState::Absent), None));

        queues.attached = Some(QUEUE.into());

        assert!(!unattached(&queues, SourceState::Live, QUEUE));
        assert!(unattached(&queues, SourceState::Live, NEXT));
    }
}
