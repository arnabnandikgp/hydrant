use {
    super::{Id, POOL, Rig, SCHEMA, SEGMENT, SMALL},
    crate::{
        journal::{
            Ended, Opened,
            follower::{
                Follower, Next, Parked,
                memory::{Memory, Op},
            },
            open_tiny,
        },
        ring::reader::{PARK, SPIN_BEFORE_PARK},
    },
    std::time::Instant,
};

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
    let parks = follower.transport.operations().len();
    assert_eq!(follower.park(), Parked::Gone);
    assert_eq!(follower.transport.operations().len(), parks);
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
