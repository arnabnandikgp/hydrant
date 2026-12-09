use {
    crate::{
        account::AccountMeta,
        routes::Routes,
        subscription::Subscription,
        tests::support::{self, Framed, Update},
    },
    bytes::Bytes,
    grpc_hydrant::frames::{Frames, Framing},
    hydrant::{
        journal::{Opened, SweepStats, Writer, open},
        shard::{Opener, Pulled, Reason, SessionHandle, Shard, Tick},
    },
    std::{
        future::Future,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Context, Wake, Waker},
        time::Duration,
    },
    tokio::{
        runtime::Builder,
        task::{LocalSet, spawn_local, yield_now},
        time::{Instant, advance},
    },
    yellowstone_grpc_proto::geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
};

const EVERY: Duration = Duration::from_secs(10);
const PERIOD: Duration = Duration::from_millis(2_500);
const STEP: Duration = Duration::from_millis(100);

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

struct Rig {
    writer: Writer<AccountMeta>,
    opener: Opener<Routes>,
}

struct Reader {
    session: SessionHandle<Routes>,
    frames: Frames,
    wakes: Arc<Wakes>,
    waker: Waker,
}

fn start() -> Rig {
    let Opened {
        writer, mut ports, ..
    } = open::<AccountMeta>(Default::default()).unwrap();
    let (shard, opener) = Shard::ticking(ports.remove(0), Routes::default(), Tick::new(EVERY));
    spawn_local(shard);
    Rig { writer, opener }
}

impl Rig {
    fn reader(&self) -> Reader {
        let session = self.opener.open(Subscription::everything(), None).unwrap();
        let wakes = Arc::new(Wakes::default());
        Reader {
            session,
            frames: Frames::default(),
            waker: Waker::from(Arc::clone(&wakes)),
            wakes,
        }
    }

    fn append(&mut self, slot: u64) {
        Update::new(support::header_for(slot, 1, 2), [0; 4]).append(&mut self.writer);
        self.writer.end_sweep(SweepStats::default());
    }
}

impl Reader {
    fn settle(&mut self) -> (Vec<SubscribeUpdate>, Pulled) {
        let mut cx = Context::from_waker(&self.waker);
        let mut chunks: Vec<Bytes> = Vec::new();
        let pulled = loop {
            let pulled = self.session.pull(&mut cx, &mut Framed(&mut self.frames));
            chunks.extend(self.frames.take());
            if !matches!(pulled, Pulled::Full | Pulled::Yielded) {
                break pulled;
            }
        };
        (support::decoded(chunks), pulled)
    }

    fn updates(&mut self) -> Vec<SubscribeUpdate> {
        self.settle().0
    }
}

fn pings(updates: &[SubscribeUpdate]) -> usize {
    updates
        .iter()
        .filter(|update| matches!(update.update_oneof, Some(UpdateOneof::Ping(_))))
        .count()
}

async fn elapse(duration: Duration) {
    advance(duration).await;
    for _ in 0..8 {
        yield_now().await;
    }
}

async fn tick_through(span: Duration) {
    for _ in 0..span.as_millis() / PERIOD.as_millis() {
        elapse(PERIOD).await;
    }
}

fn phases() -> impl Iterator<Item = Duration> {
    (0..=PERIOD.as_millis() as u64 / STEP.as_millis() as u64).map(|step| STEP * step as u32)
}

fn run(test: impl Future<Output = ()>) {
    let runtime = Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    LocalSet::new().block_on(&runtime, test);
}

struct Trace {
    started: Instant,
    pings: Vec<Duration>,
    frames: Vec<Duration>,
    closed: Option<Duration>,
}

impl Trace {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            pings: Vec::new(),
            frames: Vec::new(),
            closed: None,
        }
    }

    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    fn observe(&mut self, reader: &mut Reader) {
        let (updates, pulled) = reader.settle();
        let now = self.now();
        for update in &updates {
            self.frames.push(now);
            if matches!(update.update_oneof, Some(UpdateOneof::Ping(_))) {
                self.pings.push(now);
            }
        }
        if matches!(pulled, Pulled::Closed(_)) && self.closed.is_none() {
            self.closed = Some(now);
        }
    }

    fn longest_silence(&self) -> Duration {
        self.frames
            .windows(2)
            .map(|pair| pair[1] - pair[0])
            .max()
            .unwrap_or_default()
    }
}

async fn watch(trace: &mut Trace, reader: &mut Reader, span: Duration) {
    for _ in 0..span.as_millis() / STEP.as_millis() {
        elapse(STEP).await;
        trace.observe(reader);
    }
}

#[test]
fn an_idle_stream_gets_a_ping_at_once_and_every_interval() {
    run(async {
        let rig = start();
        let mut reader = rig.reader();

        let first = reader.updates();
        assert_eq!((pings(&first), first.len()), (1, 1));
        assert!(first[0].created_at.is_some());
        assert!(reader.updates().is_empty());

        tick_through(EVERY / 2).await;
        assert!(reader.updates().is_empty());
        let woken = reader.wakes.0.load(Relaxed);

        tick_through(EVERY / 2).await;
        assert!(reader.wakes.0.load(Relaxed) > woken);
        assert_eq!(pings(&reader.updates()), 1);

        tick_through(EVERY).await;
        assert_eq!(pings(&reader.updates()), 1);
        tick_through(EVERY / 2).await;
        assert!(reader.updates().is_empty());
    });
}

#[test]
fn a_quiet_stream_never_waits_longer_than_the_interval_for_a_frame_at_any_phase() {
    for phase in phases() {
        run(async move {
            let rig = start();
            elapse(phase).await;
            let mut reader = rig.reader();
            let mut trace = Trace::new();
            trace.observe(&mut reader);

            watch(&mut trace, &mut reader, EVERY * 10).await;

            assert_eq!(trace.pings[0], Duration::ZERO);
            assert!(trace.longest_silence() <= EVERY, "phase {phase:?}");
            assert!(trace.pings.len() >= 10, "phase {phase:?}");
            assert!(trace.closed.is_none());
        });
    }
}

#[test]
fn a_stream_that_goes_quiet_after_data_is_pinged_within_the_interval_at_any_phase() {
    for phase in phases() {
        run(async move {
            let mut rig = start();
            let mut reader = rig.reader();
            let mut trace = Trace::new();
            trace.observe(&mut reader);
            watch(&mut trace, &mut reader, phase).await;

            rig.append(1);
            let appended = trace.now();
            trace.observe(&mut reader);
            watch(&mut trace, &mut reader, EVERY + PERIOD).await;

            let frame = *trace.frames.iter().find(|at| **at >= appended).unwrap();
            let ping = trace.pings.iter().find(|at| **at > frame).unwrap();
            assert!(*ping - frame <= EVERY, "phase {phase:?}");
            let silence = trace.frames.windows(2).map(|pair| pair[1] - pair[0]);
            assert!(silence.max().unwrap() <= EVERY, "phase {phase:?}");
        });
    }
}

#[test]
fn a_busy_stream_is_pinged_every_interval_at_any_phase() {
    for phase in phases() {
        run(async move {
            let mut rig = start();
            let mut reader = rig.reader();
            let mut trace = Trace::new();
            trace.observe(&mut reader);
            watch(&mut trace, &mut reader, phase).await;

            for slot in 1..=40 {
                rig.append(slot);
                trace.observe(&mut reader);
                watch(&mut trace, &mut reader, EVERY / 4 - STEP).await;
            }

            assert!(trace.pings.len() >= 10, "phase {phase:?}");
            let gaps = trace.pings.windows(2).map(|pair| pair[1] - pair[0]);
            assert!(gaps.max().unwrap() <= EVERY + STEP, "phase {phase:?}");
            assert!(trace.closed.is_none());
        });
    }
}

#[test]
fn a_silent_live_source_keeps_streams_open_and_pinged() {
    run(async {
        let mut rig = start();
        let mut reader = rig.reader();
        rig.append(41);
        rig.append(42);
        elapse(EVERY / 2).await;
        assert_eq!(reader.updates().len(), 3);

        let mut trace = Trace::new();
        watch(&mut trace, &mut reader, EVERY * 5).await;

        assert!(trace.closed.is_none());
        assert!(trace.pings.len() >= 4);
    });
}

#[test]
fn complete_from_reports_the_floor_and_none_before_the_first_record() {
    run(async {
        let mut rig = start();
        assert_eq!(rig.opener.complete_from(), None);

        rig.append(5);
        assert!(rig.opener.complete_from().is_some());
    });
}

mod closing {
    use {super::*, hydrant::journal::Ended, tokio::time::timeout};

    const REPLAY_FROM: u64 = 2;

    fn running() -> (Rig, Shard<Routes>) {
        let Opened {
            writer, mut ports, ..
        } = open::<AccountMeta>(Default::default()).unwrap();
        let (shard, opener) = Shard::new(ports.remove(0), Routes::default());
        let mut rig = Rig { writer, opener };
        (1..=3).for_each(|slot| rig.append(slot));
        (rig, shard)
    }

    #[test]
    fn the_shard_exits_without_waiting_for_a_paused_replay() {
        run(async {
            let (rig, shard) = running();
            let paused = rig
                .opener
                .open(Subscription::everything(), Some(REPLAY_FROM))
                .unwrap();
            rig.writer.close(Ended::Shutdown);

            let report = timeout(EVERY, shard).await;

            assert!(report.is_ok());
            drop(paused);
        });
    }

    #[test]
    fn opens_after_the_close_are_refused_unavailable() {
        run(async {
            let (rig, shard) = running();
            let opener = rig.opener.clone();
            rig.writer.close(Ended::Shutdown);
            shard.await;

            for from in [None, Some(REPLAY_FROM)] {
                let Err(refused) = opener.open(Subscription::everything(), from) else {
                    panic!("an open after the close must be refused");
                };
                assert_eq!(refused.reason, Reason::Shutdown);
                assert_eq!(refused.resume, opener.complete_from());
            }
        });
    }
}
