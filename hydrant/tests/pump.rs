mod toy;

use {
    hydrant::{
        journal::{Cause, Ended, JournalConfig, Lost, Opened, Port, Read, Writer, open},
        pump::{INLINE_DRAFTS, Polled, Pump, Source, SourceState, SourceStats},
        shutdown::ShutdownSignal,
    },
    std::{collections::VecDeque, sync::mpsc},
    toy::{Item, Seen, Shape, put, seen},
};

enum Step {
    Event(u64, u64, usize),
    Gap(Cause, Lost),
    Empty,
}

fn item(position: u64, id: u64, size: usize) -> Step {
    Step::Event(position, id, size)
}

struct Script(VecDeque<Step>);

impl Source for Script {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        match self.0.pop_front() {
            Some(Step::Event(position, id, size)) => put(writer, position, id, size),
            Some(Step::Gap(cause, lost)) => writer.gap(cause, lost),
            Some(Step::Empty) => return Polled::Empty,
            None => return Polled::End,
        }
        Polled::Progress
    }

    fn idle(&mut self) {}
}

fn opened() -> Opened<Item> {
    open(JournalConfig::default()).unwrap()
}

#[test]
fn a_torn_assembly_appends_a_gap_naming_the_lane() {
    let Opened {
        writer, mut ports, ..
    } = opened();
    let script = VecDeque::from([
        Step::Gap(Cause::Torn { lane: 3 }, Lost::Unknown),
        item(1, 9, 8),
    ]);

    let report = Pump::new(Script(script), writer, ShutdownSignal::process())
        .unwrap()
        .run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    assert_eq!(
        seen(port.read(&mut cursor)),
        Seen {
            seq: 0,
            horizon: 0,
            shape: Shape::Gap {
                cause: Cause::Torn { lane: 3 },
                resume: 1
            }
        }
    );
    let second = seen(port.read(&mut cursor));
    assert_eq!((second.shape, second.horizon), (Shape::Event(9), 1));
    assert!(matches!(
        port.read(&mut cursor),
        Read::Ended(Ended::SourceExhausted)
    ));
    assert_eq!(
        (
            report.events,
            report.by_cause[Cause::Torn { lane: 0 }.index()]
        ),
        (1, 1)
    );
}

struct CountingScript {
    script: Script,
    stats: SourceStats,
}

impl Source for CountingScript {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        self.script.poll(writer)
    }

    fn idle(&mut self) {}

    fn stats(&self) -> SourceStats {
        self.stats
    }
}

#[test]
fn a_loss_gap_lands_between_the_updates_it_was_reported_between_and_is_counted_in_accounts() {
    let Opened {
        writer,
        mut ports,
        observer,
        ..
    } = opened();
    let lost = Cause::Dropped { lane: 5, events: 3 };
    let mut stats = SourceStats::default();
    stats.cells = 12;
    stats.rejected_cells = 45;
    let source = CountingScript {
        script: Script(VecDeque::from([
            item(1, 10, 8),
            Step::Empty,
            Step::Gap(lost, Lost::Unknown),
            item(2, 20, 8),
        ])),
        stats,
    };

    let report = Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    let first = seen(port.read(&mut cursor));
    assert_eq!((first.shape, first.horizon), (Shape::Event(10), 1));
    let second = seen(port.read(&mut cursor));
    assert_eq!(
        second.shape,
        Shape::Gap {
            cause: lost,
            resume: 2
        }
    );
    let third = seen(port.read(&mut cursor));
    assert_eq!((third.shape, third.horizon), (Shape::Event(20), 2));
    assert!(matches!(port.read(&mut cursor), Read::Ended(_)));
    assert_eq!(
        (
            report.events,
            report.by_cause[Cause::Dropped { lane: 0, events: 0 }.index()],
            report.lost,
            report.gaps(),
            report.rejected_cells
        ),
        (2, 1, 3, 1, 45)
    );
    assert_eq!(
        (observer.pump().cells, observer.pump().rejected_cells),
        (12, 45)
    );
}

#[test]
fn an_empty_poll_ends_the_sweep_and_a_requested_shutdown_closes_the_journal() {
    let Opened {
        writer,
        mut ports,
        observer,
        ..
    } = opened();
    let (signal, trigger) = ShutdownSignal::manual();
    trigger.request();
    let source = Script(VecDeque::from([item(1, 1, 8), Step::Empty, item(2, 2, 8)]));

    let report = Pump::new(source, writer, signal).unwrap().run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    assert_eq!(toy::id_of(port.read(&mut cursor)), 1);
    assert!(matches!(
        port.read(&mut cursor),
        Read::Ended(Ended::Shutdown)
    ));
    assert_eq!(report.events, 1);
    assert_eq!(observer.ended(), Some(Ended::Shutdown));
}

#[test]
fn a_sweep_without_an_empty_poll_ends_after_a_fixed_number_of_polls() {
    const POLLS: u64 = 1_000;
    let Opened { writer, .. } = opened();
    let (signal, trigger) = ShutdownSignal::manual();
    trigger.request();
    let source = Script((1..=POLLS).map(|id| item(id, id, 8)).collect());

    let report = Pump::new(source, writer, signal).unwrap().run();

    assert!((1..POLLS).contains(&report.events), "{}", report.events);
}

fn complete_from_after(script: impl IntoIterator<Item = Step>) -> Option<u64> {
    let Opened {
        writer, observer, ..
    } = opened();
    Pump::new(
        Script(script.into_iter().collect()),
        writer,
        ShutdownSignal::process(),
    )
    .unwrap()
    .run();
    observer.complete_from()
}

fn dropped(lost: Lost) -> Step {
    Step::Gap(Cause::Dropped { lane: 1, events: 2 }, lost)
}

#[test]
fn a_dropped_gap_from_the_ring_raises_complete_from_past_the_lane_horizon_it_carries() {
    let horizon = 101;

    let complete_from = complete_from_after([
        item(100, 1, 8),
        dropped(Lost::AtMost(horizon)),
        item(100, 2, 8),
    ]);

    assert_eq!(complete_from, Some(horizon + 1));
}

#[test]
fn a_torn_or_reconnected_gap_from_the_ring_leaves_complete_from_to_the_next_event() {
    let torn = Step::Gap(Cause::Torn { lane: 1 }, Lost::Unknown);
    let reconnected = Step::Gap(Cause::Reconnected, Lost::Unknown);

    let before_the_next_event = complete_from_after([item(100, 1, 8), torn, reconnected]);
    let after_the_next_event = complete_from_after([
        item(100, 1, 8),
        Step::Gap(Cause::Torn { lane: 1 }, Lost::Unknown),
        item(105, 2, 8),
    ]);

    assert_eq!(before_the_next_event, Some(101));
    assert_eq!(after_the_next_event, Some(106));
}

struct Watched {
    script: Script,
    states: Vec<SourceState>,
    ended: usize,
}

impl Source for Watched {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        let polled = self.script.poll(writer);
        self.ended += matches!(polled, Polled::Empty) as usize;
        polled
    }

    fn idle(&mut self) {}

    fn state(&self) -> SourceState {
        let last = self.states.len() - 1;
        self.states[self.ended.saturating_sub(1).min(last)]
    }
}

#[test]
fn a_publisher_death_is_appended_once_per_transition_into_the_dead_state() {
    use SourceState::{Absent, Live, PublisherDead as Dead};
    let Opened {
        writer,
        mut ports,
        observer,
        ..
    } = opened();
    let source = Watched {
        script: Script(VecDeque::from([
            item(1, 10, 8),
            Step::Empty,
            Step::Empty,
            Step::Empty,
            Step::Empty,
            Step::Empty,
            Step::Empty,
            Step::Empty,
        ])),
        states: vec![Live, Dead, Dead, Live, Dead, Dead, Absent],
        ended: 0,
    };

    let report = Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();

    assert_eq!(
        (report.by_cause[Cause::PublisherGone.index()], report.gaps()),
        (2, 2)
    );
    assert_eq!(observer.pump().gaps, [0, 0, 0, 0, 2, 0]);
    let port = &mut ports[0];
    let mut cursor = port.start();
    assert_eq!(seen(port.read(&mut cursor)).shape, Shape::Event(10));
    let gone = seen(port.read(&mut cursor));
    assert_eq!(
        gone.shape,
        Shape::Gap {
            cause: Cause::PublisherGone,
            resume: 2
        }
    );
}

struct Holding {
    script: Script,
    held: Vec<(u64, u64, usize)>,
}

impl Holding {
    fn behind(held: impl IntoIterator<Item = (u64, u64, usize)>, script: Script) -> Self {
        Self {
            script,
            held: held.into_iter().collect(),
        }
    }
}

impl Source for Holding {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        self.script.poll(writer)
    }

    fn idle(&mut self) {}

    fn finish(&mut self, writer: &mut Writer<Item>) {
        for (position, id, size) in self.held.drain(..) {
            put(writer, position, id, size);
        }
    }
}

#[test]
fn a_requested_shutdown_journals_what_the_source_still_holds_before_it_closes() {
    let Opened {
        writer, mut ports, ..
    } = opened();
    let (signal, trigger) = ShutdownSignal::manual();
    trigger.request();
    let source = Holding::behind(
        [(2, 2, 8), (3, 3, 8)],
        Script(VecDeque::from([item(1, 1, 8)])),
    );

    let report = Pump::new(source, writer, signal).unwrap().run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    for id in 1..=3 {
        assert_eq!(toy::id_of(port.read(&mut cursor)), id);
    }
    assert!(matches!(
        port.read(&mut cursor),
        Read::Ended(Ended::Shutdown)
    ));
    assert_eq!(report.events, 3);
}

#[test]
fn the_end_of_a_source_journals_what_it_still_holds_before_it_closes() {
    let Opened {
        writer, mut ports, ..
    } = opened();
    let source = Holding::behind([(2, 2, 8)], Script(VecDeque::from([item(1, 1, 8)])));

    let report = Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    assert_eq!(toy::id_of(port.read(&mut cursor)), 1);
    assert_eq!(toy::id_of(port.read(&mut cursor)), 2);
    assert!(matches!(
        port.read(&mut cursor),
        Read::Ended(Ended::SourceExhausted)
    ));
    assert_eq!(report.events, 2);
}

struct Unreadable(Script);

impl Source for Unreadable {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        self.0.poll(writer)
    }

    fn idle(&mut self) {}

    fn ended(&self) -> Ended {
        Ended::Shutdown
    }
}

fn end_of(source: impl Source<Meta = Item>) -> Ended {
    let Opened {
        writer, mut ports, ..
    } = opened();

    Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();

    let port = &mut ports[0];
    let mut cursor = port.start();
    assert_eq!(toy::id_of(port.read(&mut cursor)), 1);
    match port.read(&mut cursor) {
        Read::Ended(ended) => ended,
        other => panic!("expected the end, got {other:?}"),
    }
}

#[test]
fn a_source_that_ends_closes_the_journal_with_the_reason_it_names() {
    let script = || Script(VecDeque::from([item(1, 1, 8)]));

    assert_eq!(end_of(script()), Ended::SourceExhausted);
    assert_eq!(end_of(Unreadable(script())), Ended::Shutdown);
}

struct Releasing {
    port: Port<Item>,
    journal_closed: mpsc::Sender<bool>,
}

impl Source for Releasing {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, _: &mut Writer<Item>) -> Polled {
        Polled::End
    }

    fn idle(&mut self) {}
}

impl Drop for Releasing {
    fn drop(&mut self) {
        let mut cursor = self.port.start();
        let closed = matches!(self.port.read(&mut cursor), Read::Ended(_));
        let _ = self.journal_closed.send(closed);
    }
}

#[test]
fn the_pump_drops_its_source_when_it_returns_and_only_after_closing_the_journal() {
    let Opened {
        writer, mut ports, ..
    } = opened();
    let (journal_closed, released) = mpsc::channel();
    let source = Releasing {
        port: ports.remove(0),
        journal_closed,
    };

    Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();

    assert_eq!(released.try_recv(), Ok(true));
}

/// Runs a script and notes, before each poll, how many records the readers could see.
struct HeadWatch {
    script: Script,
    observer: hydrant::journal::Observer<Item>,
    visible: mpsc::Sender<u64>,
}

impl Source for HeadWatch {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        self.visible.send(self.observer.head()).unwrap();
        self.script.poll(writer)
    }

    fn idle(&mut self) {}
}

fn heads_seen_by_each_poll(script: impl IntoIterator<Item = Step>) -> Vec<u64> {
    let Opened {
        writer, observer, ..
    } = opened();
    let (visible, seen) = mpsc::channel();
    let source = HeadWatch {
        script: Script(script.into_iter().collect()),
        observer,
        visible,
    };
    Pump::new(source, writer, ShutdownSignal::manual().0)
        .unwrap()
        .run();
    seen.try_iter().collect()
}

fn items(ids: std::ops::Range<u64>) -> impl Iterator<Item = Step> {
    ids.map(|id| item(id, id, 8))
}

#[test]
fn a_pump_that_keeps_up_publishes_each_record_as_it_is_written() {
    let heads = heads_seen_by_each_poll(items(0..40));

    assert_eq!(heads, (0..=40).collect::<Vec<u64>>());
}

#[test]
fn a_pump_that_is_behind_publishes_in_batches_until_its_source_runs_dry() {
    const SWEEP: u64 = 64;
    const BATCH: u64 = 16;
    let script = items(0..SWEEP + 21)
        .chain([Step::Empty])
        .chain(items(SWEEP + 21..SWEEP + 40));

    let heads = heads_seen_by_each_poll(script);

    let (first_sweep, rest) = heads.split_at(SWEEP as usize);
    assert_eq!(first_sweep, (0..SWEEP).collect::<Vec<u64>>());
    let (behind, caught_up) = rest.split_at(22);
    let batched: Vec<u64> = (0..22).map(|poll| SWEEP + poll / BATCH * BATCH).collect();
    assert_eq!(behind, batched);
    // the empty poll ended the sweep, which published the records before it, and from there each record is published as it is written
    assert_eq!(caught_up, (SWEEP + 21..=SWEEP + 40).collect::<Vec<u64>>());
}
