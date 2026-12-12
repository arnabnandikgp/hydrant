use {
    super::{
        dirs::RingDirs,
        plan::{ONLY_SUBSCRIBER_SLOT, SUBSCRIBER_SLOTS},
        publishable::Assembled,
        reader_lock::{Inheritance, Intent, LockError, ReaderLock},
        slot_claim::SlotClaim,
        watcher::{StreamWatcher, Watch},
    },
    crate::pump::SourceState,
    agave_event_system::subscriber::{
        AvailableStream, StreamExplorer, Subscriber, SubscriberOwner, TryConnectError,
        TryConnectTypedError, TryRecoverError, TryRecoverTypedError, Typed,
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
    /// The reader lock says this reader's predecessor may hold the stream's one subscriber slot, and the slot is held by a subscriber that did not join with the owner tag the lock records: a subscriber that is not hydrant, or a hydrant reader that keeps its state in another directory, took it. The slot is left to it.
    SlotHeldByAnotherSubscriber,
    /// The stream's schema is not the one of this reader's event.
    SchemaMismatch,
    /// Another reader of the stream, in this process or another, holds the reader lock of this state directory or the claim on the stream's queue, which a reader that keeps its state in another directory takes too.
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
            Self::SlotHeldByAnotherSubscriber => out.write_str(
                "the subscriber slot this reader's predecessor may have held is held by a \
                 subscriber that did not join with the owner tag of the reader lock, and is left \
                 to it: another subscriber is attached to the stream",
            ),
            Self::SchemaMismatch => {
                out.write_str("the stream has a different schema than this reader")
            }
            Self::ReaderRunning => out.write_str(
                "another reader of this stream holds the reader lock or the claim on the queue",
            ),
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
            TryRecoverTypedError::Recovery(TryRecoverError::OwnerMismatch) => {
                Self::SlotHeldByAnotherSubscriber
            }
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

/// What a reader holds against every other reader: the lock of its state directory, and its claim to the slot of the queue it attached to last.
struct Hold {
    lock: ReaderLock,
    claim: Option<SlotClaim>,
}

impl Hold {
    fn of(lock: ReaderLock) -> Self {
        Self { lock, claim: None }
    }
}

pub(super) struct Attacher {
    events_dir: PathBuf,
    watcher: StreamWatcher,
    hold: Hold,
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
            hold: Hold::of(lock),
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
            let Some((subscriber, joined)) = connect::<E>(published, &mut self.hold)? else {
                match attempt == ATTACH_ATTEMPTS {
                    true => return Err(ConnectError::NotPublished),
                    false => continue,
                }
            };
            #[cfg(test)]
            crash_point::stop_after_connect();
            let after = self.watcher.refresh();
            if before.generation == after.generation || attempt == ATTACH_ATTEMPTS {
                self.hold
                    .lock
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

/// A reader claims the slot of the queue before it writes its intent, and keeps the claim with the subscriber it makes.
/// An intent says a slot may have been taken with the owner tag it records, and the next holder of the reader lock recovers the only slot on that tag. A reader killed between its intent and its join leaves the intent behind for a slot it never took, which a reader that keeps its state elsewhere, or a subscriber that is not hydrant, may hold by then: the claim is refused for as long as such a reader lives, and the ring refuses the recovery of a slot that was joined with another tag or none, so the slot is left to its holder, dead or alive, and the reader is refused.
///
/// An attach that makes no subscriber leaves the lock as it found it, and lays no claim: an intent kept after a join that was refused would hand the next holder the slot of the subscriber that refused this one.
fn connect<E: Assembled>(
    published: Published<'_>,
    hold: &mut Hold,
) -> Result<Connected<E>, ConnectError> {
    let claimed = hold
        .claim
        .as_ref()
        .is_some_and(|claim| claim.is_to(published.queue));
    let laid = match claimed {
        true => None,
        false => {
            let link = published.watcher.queue_link(published.queue);
            match SlotClaim::lay(&link, published.queue)? {
                Some(claim) => Some(claim),
                None => return Ok(None),
            }
        }
    };
    let intent = hold
        .lock
        .begin_attach(published.queue)
        .map_err(ConnectError::Lock)?;
    #[cfg(test)]
    crash_point::stop_before_join();
    let connected = connect_as::<E>(published, intent);
    match connected {
        Ok(Some(_)) => hold.claim = laid.or(hold.claim.take()),
        _ => hold.lock.abandon_attach().map_err(ConnectError::Lock)?,
    }
    connected
}

fn connect_as<E: Assembled>(
    published: Published<'_>,
    intent: Intent,
) -> Result<Connected<E>, ConnectError> {
    const { assert!(SUBSCRIBER_SLOTS == 1 && ONLY_SUBSCRIBER_SLOT < SUBSCRIBER_SLOTS) };
    let Intent { inheritance, owner } = intent;
    let owner = owner.map(SubscriberOwner::new);
    let Some(stream) = published.open::<E>()? else {
        return Ok(None);
    };
    match join::<E>(stream, owner) {
        Err(ConnectError::SubscriberSlotsExhausted) if inheritance.holds_the_only_slot() => {
            let Some(stream) = published.open::<E>()? else {
                return Ok(None);
            };
            Ok(Some((
                recover::<E>(stream, owner)?,
                inheritance.recovered(),
            )))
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

/// Joins as `owner`, which the slot then records in the step that takes it, or with no owner for a lock whose record names none.
fn owned(stream: AvailableStream, owner: Option<SubscriberOwner>) -> AvailableStream {
    match owner {
        Some(owner) => stream.owned_by(owner),
        None => stream,
    }
}

/// Recovers the only slot on the owner tag the reader lock records, so only a slot joined with that tag is taken; any other is left to its subscriber and refused as `SlotHeldByAnotherSubscriber`. A lock whose record names no owner was written by a reader that joined with none, and its slot is recovered as that reader would have.
fn recover<E: Assembled>(
    stream: AvailableStream,
    owner: Option<SubscriberOwner>,
) -> Result<Subscriber<Typed<E>>, ConnectError> {
    // SAFETY: the stream was opened as the queue the reader lock recorded, checked after the open, so the slot is the one the lock speaks for. With an owner, the ring takes the slot only if its subscriber joined with the tag the lock records, in one compare-and-swap of the slot word that never writes a free slot, and a subscriber that is not hydrant joins with no tag or another, so its slot is refused and left whenever it joined, during the recovery too. The tag is drawn by a reader of this state directory and handed down to its successors, so the slot was joined by a reader of this directory; the held lock proves each of them has exited or forgotten its subscriber without releasing it, and the claim this reader holds on the queue's own file, which every reader lays before it joins and keeps while it may hold the slot, proves it of a reader of another directory that came to hold the same tag. Without an owner, the record was written by a reader that joined with none, before readers recorded one, and the slot is taken whoever holds it, as that reader's successor always did: the lock and the claim prove no hydrant reader holds it, and a subscriber that is not hydrant cannot be told from that reader until the stream is published anew
    Ok(unsafe { owned(stream, owner).try_recover_typed::<E>(ONLY_SUBSCRIBER_SLOT) }?)
}

fn join<E: Assembled>(
    stream: AvailableStream,
    owner: Option<SubscriberOwner>,
) -> Result<Subscriber<Typed<E>>, ConnectError> {
    // SAFETY: every publisher of the stream is a `Lane`, whose `publish` sends one update as one batch of at most `MAX_CHUNKS` cells and rejects a larger update before sending
    unsafe { owned(stream, owner).try_connect_typed_retained::<E>(E::MAX_PUBLISH_BATCH) }
        .map_err(ConnectError::from)
}

#[cfg(test)]
pub(super) mod crash_point {
    use std::{fs, thread};

    pub(in crate::ring) const STOP_MARKER: &str = "HYDRANT_TEST_STOP_AFTER_CONNECT";
    pub(in crate::ring) const STOP_BEFORE_JOIN: &str = "HYDRANT_TEST_STOP_BEFORE_JOIN";

    pub(super) fn stop_after_connect() {
        stop_at(STOP_MARKER, b"connected");
    }

    /// Stops a reader that has laid its claim and written its intent and has not joined.
    pub(super) fn stop_before_join() {
        stop_at(STOP_BEFORE_JOIN, b"intends");
    }

    fn stop_at(point: &str, reached: &[u8]) {
        if let Some(marker) = std::env::var_os(point) {
            fs::write(marker, reached).unwrap();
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
                toy::{ScratchDir, Toy, ToyHeader, toy_stream, without_forks},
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
                let mut lock = hold(&dirs);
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

        fn hold(dirs: &RingDirs) -> Hold {
            Hold::of(ReaderLock::acquire(dirs.state(), Toy::STREAM.as_str()).unwrap())
        }

        fn refused(scratch: &ScratchDir, published: Published<'_>) -> bool {
            let mut lock = hold(&RingDirs::from(&scratch.path));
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
            let foreign = join::<Toy>(published.open::<Toy>().unwrap().unwrap(), None).unwrap();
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
                let mut interrupted = hold(&dirs);
                let intent = interrupted.lock.begin_attach(&queue).unwrap();
                let owner = intent.owner.map(SubscriberOwner::new);
                std::mem::forget(
                    join::<Toy>(published.open::<Toy>().unwrap().unwrap(), owner).unwrap(),
                );
                drop(interrupted);
                let mut lock = hold(&dirs);

                assert!(connect::<Toy>(replaced, &mut lock).unwrap().is_none());
                let joined = connect::<Toy>(published, &mut lock).unwrap();
                assert!(matches!(joined, Some((_, Joined::Fresh))));
            });
        }

        #[test]
        fn a_slot_is_not_recovered_on_an_intent_while_a_reader_with_its_state_elsewhere_holds_it_nor_once_it_is_gone_but_by_a_reader_of_that_state()
         {
            let scratch = ScratchDir::new("attach-claimed");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };
            let state = |name: &str| RingDirs::from(scratch.path.join(name));
            without_forks(|| {
                let mut elsewhere = hold(&state("elsewhere"));
                let live = connect::<Toy>(published, &mut elsewhere).unwrap();
                let mut killed = hold(&state("interrupted"));
                killed.lock.begin_attach(&queue).unwrap();
                drop(killed);
                let mut successor = hold(&state("interrupted"));

                let while_held = connect::<Toy>(published, &mut successor);
                std::mem::forget(live);
                drop(elsewhere);
                let once_gone = connect::<Toy>(published, &mut successor);
                drop(successor);
                let by_its_state = connect::<Toy>(published, &mut hold(&state("elsewhere")));

                assert!(matches!(while_held, Err(ConnectError::ReaderRunning)));
                assert!(matches!(
                    once_gone,
                    Err(ConnectError::SlotHeldByAnotherSubscriber)
                ));
                assert!(matches!(by_its_state, Ok(Some((_, Joined::Fresh)))));
            });
        }

        #[test]
        fn a_slot_another_subscriber_took_after_a_killed_reader_wrote_its_intent_is_refused_and_left_to_it()
         {
            let scratch = ScratchDir::new("attach-foreign-after-intent");
            let (_system, stream) = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let dirs = RingDirs::from(&scratch.path);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };
            without_forks(|| {
                let mut killed = hold(&dirs);
                killed.lock.begin_attach(&queue).unwrap();
                drop(killed);
                let mut foreign =
                    join::<Toy>(published.open::<Toy>().unwrap().unwrap(), None).unwrap();
                let mut successor = hold(&dirs);

                let refused = connect::<Toy>(published, &mut successor);
                let again = connect::<Toy>(published, &mut successor);

                assert!(matches!(
                    refused,
                    Err(ConnectError::SlotHeldByAnotherSubscriber)
                ));
                assert!(matches!(
                    again,
                    Err(ConnectError::SlotHeldByAnotherSubscriber)
                ));
                assert_eq!(foreign.slot_index(), ONLY_SUBSCRIBER_SLOT);
                let header = ToyHeader { key: 0, version: 1 };
                stream.try_lane().unwrap().publish(&header, b"x").unwrap();
                assert!(
                    foreign.try_recv().is_ok(),
                    "the foreign subscriber keeps reading"
                );
            });
        }

        #[test]
        fn a_reader_that_attaches_again_to_the_queue_it_claimed_is_not_refused_by_its_own_claim() {
            let scratch = ScratchDir::new("attach-claimed-twice");
            let _stream = toy_stream(&scratch.path);
            let (watcher, queue) = watcher_of(&scratch);
            let published = Published {
                events_dir: &scratch.path,
                watcher: &watcher,
                queue: &queue,
            };
            without_forks(|| {
                let mut lock = hold(&RingDirs::from(&scratch.path));
                drop(connect::<Toy>(published, &mut lock).unwrap());

                let again = connect::<Toy>(published, &mut lock);

                assert!(matches!(again, Ok(Some((_, Joined::Fresh)))));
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
