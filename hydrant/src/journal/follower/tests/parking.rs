use {
    super::{Id, POOL, Rig, SCHEMA, SEGMENT, SMALL},
    crate::{
        journal::{
            Ended, Opened,
            follower::{
                Follower, MOST_POLLS_PER_CLOCK, Next, Parked, Spare, Transport, Width,
                memory::{Memory, Op},
            },
            open_tiny,
        },
        ring::reader::{PARK, SPIN_BEFORE_PARK},
    },
    std::{cell::RefCell, io, rc::Rc, time::Instant},
};

const LAST_EVENTS: usize = 2;

// the daemon's last acts: it publishes two events, shuts the journal down, and exits
fn publish_and_shut_down(rig: Rig) {
    rig.put_many(LAST_EVENTS, SMALL);
    let Rig { writer, .. } = rig;
    let writer = Rc::into_inner(writer).expect("the only writer");
    writer.into_inner().close(Ended::Shutdown);
}

fn reads_the_last_events_then_the_shutdown<T: Transport>(follower: &mut Follower<Id, T>) {
    for _ in 0..LAST_EVENTS {
        assert!(matches!(follower.next(), Next::Event(_)));
    }
    assert!(matches!(follower.next(), Next::Ended(Ended::Shutdown)));
}

/// A journal whose daemon, between the follower's load of the head and its question whether the daemon exited, publishes its last events, shuts the journal down and exits.
struct ExitsWhenAsked {
    memory: Memory<Id>,
    last_acts: RefCell<Option<Rig>>,
}

impl Transport for ExitsWhenAsked {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.memory.load(at, width)
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        self.memory.copy(at, out)
    }

    fn park(&self, seen: u64) -> Parked {
        self.memory.park(seen)
    }

    fn gone(&self) -> bool {
        if let Some(rig) = self.last_acts.take() {
            publish_and_shut_down(rig);
        }
        true
    }
}

#[test]
fn a_head_that_already_moved_returns_woken_without_asking_the_transport() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    rig.put(SMALL);
    rig.publish();

    assert_eq!(follower.park(), Parked::Woken);

    assert!(
        !follower
            .transport
            .operations()
            .iter()
            .any(|op| matches!(op, Op::Park(_)))
    );
}

#[test]
fn an_idle_follower_spins_for_one_cycle_then_parks_once_on_the_head_word_it_saw() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower
        .transport
        .script_parks([Parked::TimedOut, Parked::Woken]);
    let before = Instant::now();

    assert_eq!(follower.park(), Parked::TimedOut);

    assert!(before.elapsed() >= SPIN_BEFORE_PARK);
    assert_eq!(follower.park(), Parked::Woken);
    let parks: Vec<_> = follower
        .transport
        .operations()
        .into_iter()
        .filter(|op| matches!(op, Op::Park(_)))
        .collect();
    assert_eq!(parks, [Op::Park(0), Op::Park(0)]);
}

#[test]
fn a_sleep_that_ended_early_answers_woken_though_nothing_was_published() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower.transport.script_parks([Parked::Woken]);

    assert_eq!(follower.park(), Parked::Woken);

    assert!(matches!(follower.next(), Next::Idle));
}

#[test]
fn a_closed_head_returns_woken_at_once() {
    let Opened {
        writer,
        observer,
        ports: _ports,
    } = open_tiny::<Id>(SEGMENT, POOL, 1);
    let mut follower = Follower::<Id, _>::over(Memory::of(&observer), SCHEMA).unwrap();
    writer.close(Ended::Shutdown);

    assert_eq!(follower.park(), Parked::Woken);
}

#[test]
fn gone_is_remembered_so_the_follower_drains_what_is_there_then_reports_it() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower.transport.script_parks([Parked::Gone]);
    assert_eq!(follower.park(), Parked::Gone);
    rig.put(SMALL);
    rig.publish();

    assert!(matches!(follower.next(), Next::Event(_)));
    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(follower.park(), Parked::Gone);
    let parks = follower
        .transport
        .operations()
        .into_iter()
        .filter(|op| matches!(op, Op::Park(_)))
        .count();
    assert_eq!(parks, 1);
}

#[test]
fn a_polling_follower_learns_the_daemon_died_from_an_idle_next_once_a_park_period_has_passed() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower.transport.kill_daemon();

    assert!(matches!(follower.next(), Next::Idle));
    std::thread::sleep(PARK);

    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(follower.park(), Parked::Gone);
}

#[test]
fn a_follower_that_polled_without_a_pause_and_then_slows_down_learns_the_daemon_died_within_the_polls_it_skips_the_clock_for()
 {
    let rig = Rig::new();
    let mut follower = rig.follower();
    for _ in 0..2_000 {
        assert!(matches!(follower.next(), Next::Idle));
    }
    follower.transport.kill_daemon();
    std::thread::sleep(PARK);

    let polls = (0..=MOST_POLLS_PER_CLOCK)
        .position(|_| matches!(follower.next(), Next::Gone))
        .expect("the clock is read once in that many polls at the least");

    assert!(polls <= MOST_POLLS_PER_CLOCK as usize);
    assert!(matches!(follower.next(), Next::Gone));
}

#[test]
fn a_dead_daemon_is_reported_only_after_everything_it_published_has_been_read() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    rig.put_many(2, SMALL);
    follower.transport.kill_daemon();
    std::thread::sleep(PARK);

    assert!(matches!(follower.next(), Next::Event(_)));
    assert!(matches!(follower.next(), Next::Event(_)));
    assert!(matches!(follower.next(), Next::Gone));
}

#[test]
fn a_daemon_that_published_its_last_events_and_shut_down_before_an_idle_follower_saw_it_exit_is_read_to_the_end()
 {
    let rig = Rig::new();
    let memory = rig.memory();
    let last_acts = RefCell::new(Some(rig));
    let mut follower =
        Follower::<Id, _>::over(ExitsWhenAsked { memory, last_acts }, SCHEMA).unwrap();
    std::thread::sleep(PARK);

    assert!(matches!(follower.next(), Next::Idle));

    reads_the_last_events_then_the_shutdown(&mut follower);
}

#[test]
fn a_sleep_that_saw_the_daemon_exit_after_it_published_its_last_events_and_shut_down_wakes_the_follower_for_them()
 {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower.transport.script_parks([Parked::Gone]);
    let mut last_acts = Some(rig);
    follower.transport.after_each(move |op| {
        if let Op::Park(_) = op
            && let Some(rig) = last_acts.take()
        {
            publish_and_shut_down(rig);
        }
    });

    assert_eq!(follower.park(), Parked::Woken);

    reads_the_last_events_then_the_shutdown(&mut follower);
}

#[test]
fn a_follower_that_knows_the_daemon_exited_parks_woken_while_a_record_it_published_is_unread() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    follower.transport.script_parks([Parked::Gone]);
    assert_eq!(follower.park(), Parked::Gone);
    rig.put_many(1, SMALL);

    assert_eq!(follower.park(), Parked::Woken);

    assert!(matches!(follower.next(), Next::Event(_)));
    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(follower.park(), Parked::Gone);
}
