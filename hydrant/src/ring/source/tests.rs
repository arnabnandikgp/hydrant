use {
    super::*,
    crate::{
        journal::{Cause, JournalConfig, Lost, Opened, open},
        ring::toy::ToyMeta,
    },
    std::{
        collections::VecDeque,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
    },
};

const SCRIPTED_DRAFT: usize = 3 << 20;

fn largest_draft_of<S: Source>(_: &S) -> usize {
    S::LARGEST_DRAFT
}

#[test]
fn a_ring_source_names_the_largest_draft_of_its_ring_attached_or_not() {
    let (publication, _) = ScriptedPublication::new([absent()]);
    let waiting =
        RingSource::<Scripted, _, _>::new(|| Err(ConnectError::NotPublished), publication).unwrap();

    assert_eq!(largest_draft_of(&attached([])), SCRIPTED_DRAFT);
    assert_eq!(largest_draft_of(&waiting), SCRIPTED_DRAFT);
}

#[test]
fn a_reader_drafts_at_most_the_cells_of_the_largest_update_and_both_bounds() {
    use crate::ring::{Publishable, Reader, toy::Toy};

    let cells = Toy::MAX_CHUNKS as usize * Toy::CHUNK_CAPACITY;

    assert_eq!(<Reader<Toy> as Ring>::LARGEST_DRAFT, cells);
    assert!((Toy::MAX_PAYLOAD..Toy::MAX_PAYLOAD + Toy::CHUNK_CAPACITY).contains(&cells));
}

enum Step {
    Chunk,
    Idle,
    Reconnect,
}

struct Scripted {
    steps: VecDeque<Step>,
    state: SourceState,
}

impl Scripted {
    fn new(steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            steps: steps.into_iter().collect(),
            state: SourceState::Live,
        }
    }
}

impl Ring for Scripted {
    type Meta = ToyMeta;
    const LARGEST_DRAFT: usize = SCRIPTED_DRAFT;

    fn poll(&mut self, writer: &mut Writer<ToyMeta>) -> Polled {
        match self.steps.pop_front() {
            Some(Step::Chunk) => Polled::Progress,
            Some(Step::Reconnect) => {
                writer.gap(Cause::Reconnected, Lost::Unknown);
                Polled::Progress
            }
            Some(Step::Idle) | None => Polled::Empty,
        }
    }

    fn finish(&mut self, writer: &mut Writer<ToyMeta>) {
        writer.gap(Cause::PublisherGone, Lost::Unknown);
    }

    fn state(&self) -> SourceState {
        self.state
    }

    fn stats(&self) -> SourceStats {
        SourceStats {
            cells: 11,
            rejected_cells: 7,
        }
    }
}

struct ScriptedPublication {
    watches: VecDeque<Watch>,
    last: Watch,
    waits: Arc<AtomicUsize>,
}

impl ScriptedPublication {
    fn new(watches: impl IntoIterator<Item = Watch>) -> (Self, Arc<AtomicUsize>) {
        let waits = Arc::new(AtomicUsize::new(0));
        let publication = Self {
            watches: watches.into_iter().collect(),
            last: absent(),
            waits: waits.clone(),
        };
        (publication, waits)
    }

    fn next(&mut self) -> Watch {
        self.last = self.watches.pop_front().unwrap_or(self.last);
        self.last
    }
}

impl Publication for ScriptedPublication {
    fn observe(&mut self) -> Watch {
        self.next()
    }

    fn wait(&mut self) -> Watch {
        self.waits.fetch_add(1, Relaxed);
        self.next()
    }
}

fn absent() -> Watch {
    Watch {
        state: SourceState::Absent,
        generation: 0,
    }
}

fn live(generation: u64) -> Watch {
    Watch {
        state: SourceState::Live,
        generation,
    }
}

fn attached(steps: impl IntoIterator<Item = Step>) -> impl Source<Meta = ToyMeta> {
    let mut ring = Some(Scripted::new(steps));
    let (publication, _) = ScriptedPublication::new([live(1)]);
    RingSource::new(move || Ok(ring.take().unwrap()), publication)
        .ok()
        .unwrap()
}

fn kinds(source: &mut impl Source<Meta = ToyMeta>, polls: usize) -> String {
    let Opened { mut writer, .. } = open::<ToyMeta>(JournalConfig::default()).unwrap();
    (0..polls)
        .map(|_| {
            let gaps = observer_gaps(&writer);
            match source.poll(&mut writer) {
                Polled::Progress if observer_gaps(&writer) > gaps => 'r',
                Polled::Progress => 'p',
                Polled::Empty => 'e',
                Polled::End => 'x',
            }
        })
        .collect()
}

fn observer_gaps(writer: &Writer<ToyMeta>) -> u64 {
    writer.stats().gaps.iter().sum()
}

#[test]
fn ring_polls_pass_through_in_order() {
    let mut source = attached([Step::Chunk, Step::Reconnect, Step::Idle, Step::Chunk]);

    assert_eq!(kinds(&mut source, 6), "prepee");
    assert_eq!(source.stats().rejected_cells, 7);
}

#[test]
fn a_ring_that_ends_ends_the_journal_as_a_shutdown_so_streams_resume_elsewhere() {
    assert_eq!(attached([]).ended(), Ended::Shutdown);
}

#[test]
fn finishing_an_attached_source_finishes_its_ring_and_a_waiting_one_has_nothing_to_finish() {
    let Opened { mut writer, .. } = open::<ToyMeta>(JournalConfig::default()).unwrap();
    attached([]).finish(&mut writer);
    assert_eq!(observer_gaps(&writer), 1);

    let (publication, _) = ScriptedPublication::new([absent()]);
    let mut waiting = RingSource::new(
        || -> Result<Scripted, ConnectError> { Err(ConnectError::NotPublished) },
        publication,
    )
    .ok()
    .unwrap();
    waiting.finish(&mut writer);
    assert_eq!(observer_gaps(&writer), 1);
}

#[test]
fn an_unpublished_stream_is_attached_in_the_poll_that_sees_it_appear() {
    let mut attempts = 0;
    let (publication, _) = ScriptedPublication::new([absent(), absent(), live(1)]);
    let mut source = RingSource::new(
        move || {
            attempts += 1;
            match attempts {
                1 => Err(ConnectError::NotPublished),
                _ => Ok(Scripted::new([Step::Chunk])),
            }
        },
        publication,
    )
    .ok()
    .unwrap();

    assert_eq!(source.state(), SourceState::Absent);
    assert_eq!(kinds(&mut source, 2), "ee");
    assert_eq!(source.state(), SourceState::Live);
    assert_eq!(kinds(&mut source, 2), "pe");
}

#[test]
fn a_live_stream_whose_attach_found_nothing_is_retried_at_every_poll_until_it_attaches() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = attempts.clone();
    let (publication, _) = ScriptedPublication::new([absent(), live(1)]);
    let mut source = RingSource::new(
        move || match counted.fetch_add(1, Relaxed) {
            0..=2 => Err(ConnectError::NotPublished),
            _ => Ok(Scripted::new([Step::Chunk])),
        },
        publication,
    )
    .ok()
    .unwrap();

    assert_eq!(kinds(&mut source, 3), "eee");
    assert_eq!(attempts.load(Relaxed), 4);
    assert_eq!(kinds(&mut source, 2), "pe");
    assert_eq!(attempts.load(Relaxed), 4);
}

#[test]
fn waiting_does_not_block_while_a_live_stream_is_not_yet_attached() {
    let (publication, waits) = ScriptedPublication::new([live(1)]);
    let mut source = RingSource::new(
        || -> Result<Scripted, ConnectError> { Err(ConnectError::NotPublished) },
        publication,
    )
    .ok()
    .unwrap();
    source.idle();
    assert_eq!(waits.load(Relaxed), 0);
}

#[test]
fn waiting_blocks_on_the_publication_and_an_attached_source_does_not() {
    let (publication, waits) = ScriptedPublication::new([]);
    let mut waiting = RingSource::new(
        || -> Result<Scripted, ConnectError> { Err(ConnectError::NotPublished) },
        publication,
    )
    .ok()
    .unwrap();
    waiting.idle();
    waiting.idle();
    assert_eq!(waits.load(Relaxed), 2);

    let mut source = attached([]);
    source.idle();
}

#[test]
fn the_statistics_of_an_attached_source_are_those_of_its_ring_and_empty_otherwise() {
    let mut waiting = RingSource::new(
        || -> Result<Scripted, ConnectError> { Err(ConnectError::NotPublished) },
        ScriptedPublication::new([]).0,
    )
    .ok()
    .unwrap();
    assert_eq!(waiting.stats(), SourceStats::default());
    waiting.idle();

    assert_eq!(attached([]).stats().cells, 11);
}

#[test]
fn the_state_of_an_attached_source_is_the_state_of_its_ring() {
    let mut ring = Scripted::new([]);
    ring.state = SourceState::PublisherDead;
    let (publication, _) = ScriptedPublication::new([live(1)]);
    let mut ring = Some(ring);
    let source = RingSource::new(move || Ok(ring.take().unwrap()), publication)
        .ok()
        .unwrap();
    assert_eq!(source.state(), SourceState::PublisherDead);
}

#[test]
fn a_stream_that_cannot_be_joined_is_fatal_at_startup() {
    for fatal in [
        ConnectError::SubscriberSlotsExhausted,
        ConnectError::SchemaMismatch,
    ] {
        let mut error = Some(fatal);
        let (publication, _) = ScriptedPublication::new([live(1)]);
        let started =
            RingSource::<Scripted, _, _>::new(move || Err(error.take().unwrap()), publication);
        assert!(started.is_err());
    }
}
