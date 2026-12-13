use {super::*, crate::ring::toy::ScratchDir, std::fs};

const STREAM: &str = "toy.stream";

struct Events(ScratchDir);

impl Events {
    fn new(name: &str) -> Self {
        Self(ScratchDir::new(&format!("watch-{name}")))
    }

    fn path(&self) -> &Path {
        &self.0.path
    }

    fn stream(&self) -> PathBuf {
        self.path().join(STREAMS_DIRECTORY_NAME).join(STREAM)
    }

    fn publish(&self, queue: &str) {
        fs::create_dir_all(self.stream()).unwrap();
        fs::write(self.stream().join("schema"), b"").unwrap();
        fs::write(self.stream().join(queue), b"").unwrap();
    }

    fn unpublish(&self) {
        fs::remove_dir_all(self.stream()).unwrap();
    }

    fn watcher(&self) -> StreamWatcher {
        StreamWatcher::new(self.path(), STREAM)
    }
}

fn watch(state: SourceState, generation: u64) -> Watch {
    Watch { state, generation }
}

#[test]
fn a_stream_that_was_never_published_is_absent_at_generation_zero() {
    let events = Events::new("never");
    assert_eq!(events.watcher().watch(), watch(SourceState::Absent, 0));
}

#[test]
fn a_stream_published_before_the_watcher_starts_is_live_at_generation_one() {
    let events = Events::new("before");
    events.publish("queue-1");
    assert_eq!(events.watcher().watch(), watch(SourceState::Live, 1));
}

#[test]
fn a_stream_published_later_is_seen_and_an_unchanged_queue_keeps_its_generation() {
    let events = Events::new("later");
    let mut watcher = events.watcher();
    assert_eq!(watcher.refresh(), watch(SourceState::Absent, 0));
    events.publish("queue-1");
    assert_eq!(watcher.wait(), watch(SourceState::Live, 1));
    assert_eq!(watcher.refresh(), watch(SourceState::Live, 1));
}

#[test]
fn removing_the_stream_makes_it_absent_and_a_new_queue_starts_a_new_generation() {
    let events = Events::new("replaced");
    events.publish("queue-1");
    let mut watcher = events.watcher();
    events.unpublish();
    assert_eq!(watcher.wait(), watch(SourceState::Absent, 1));
    events.publish("queue-2");
    assert_eq!(watcher.wait(), watch(SourceState::Live, 2));
}

#[test]
fn a_queue_replaced_in_place_is_a_new_generation() {
    let events = Events::new("swapped");
    events.publish("queue-1");
    let mut watcher = events.watcher();
    events.unpublish();
    events.publish("queue-2");
    assert_eq!(watcher.wait(), watch(SourceState::Live, 2));
}

#[test]
fn the_directory_is_looked_at_once_per_period() {
    let events = Events::new("period");
    let before = Instant::now();
    let mut watcher = events.watcher();
    events.publish("queue-1");
    assert_eq!(watcher.observe(before), watch(SourceState::Absent, 0));
    assert_eq!(
        watcher.observe(before + 10 * RESCAN_PERIOD),
        watch(SourceState::Live, 1)
    );
}

#[test]
fn a_publisher_path_names_its_process() {
    let events = Events::new("link");
    fs::create_dir_all(events.stream()).unwrap();
    let queue = events.stream().join("queue-1");
    std::os::unix::fs::symlink("/proc/4242/fd/9", &queue).unwrap();
    assert_eq!(publisher_of(&queue), Some(4242));
    fs::write(events.stream().join("queue-2"), b"").unwrap();
    assert_eq!(publisher_of(&events.stream().join("queue-2")), None);
}

#[test]
fn a_queue_linked_to_more_than_a_descriptor_of_a_process_has_no_publisher_to_watch() {
    let events = Events::new("link-strict");
    fs::create_dir_all(events.stream()).unwrap();
    for (queue, target) in [
        ("queue-1", "/proc/4242"),
        ("queue-2", "/proc/4242/fd/9/../../../1/fd/0"),
        ("queue-3", "/proc/4242/fd/../root/queue"),
        ("queue-4", "/proc/4242/root/queue"),
    ] {
        let queue = events.stream().join(queue);
        std::os::unix::fs::symlink(target, &queue).unwrap();
        assert_eq!(publisher_of(&queue), None, "{target}");
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use {
        super::*,
        crate::ring::{
            Publishable,
            toy::{Spawned, Toy, spawn, toy_stream},
        },
        std::process::Command,
    };

    fn toy_watcher(events: &Events) -> StreamWatcher {
        StreamWatcher::new(events.path(), Toy::STREAM.as_str())
    }

    fn fake_publisher(events: &Events) -> Spawned {
        fake_publisher_of(events, "queue-1")
    }

    fn fake_publisher_of(events: &Events, queue: &str) -> Spawned {
        let child = spawn(Command::new("sleep").arg("600"));
        fs::create_dir_all(events.stream()).unwrap();
        std::os::unix::fs::symlink(
            format!("/proc/{}/fd/0", child.id()),
            events.stream().join(queue),
        )
        .unwrap();
        child
    }

    #[test]
    fn a_publisher_that_dies_and_is_replaced_between_two_looks_leaves_its_successor_live() {
        let events = Events::new("death-and-successor");
        let mut first = fake_publisher(&events);
        let mut watcher = toy_watcher(&events);
        assert_eq!(watcher.watch(), watch(SourceState::Live, 1));

        first.kill().unwrap();
        first.wait().unwrap();
        events.unpublish();
        let mut successor = fake_publisher_of(&events, "queue-2");

        let seen = watcher.wait();
        successor.kill().unwrap();
        successor.wait().unwrap();
        assert_eq!(seen, watch(SourceState::Live, 2));
    }

    #[test]
    fn a_wiped_events_directory_kept_alive_by_an_open_file_is_followed_to_its_successor() {
        let events = Events::new("pinned-wipe");
        let mut watcher = toy_watcher(&events);
        let stream = toy_stream(events.path());
        assert_eq!(watcher.wait(), watch(SourceState::Live, 1));
        let _pin = fs::File::create(events.path().join("pin")).unwrap();

        drop(stream);
        assert_eq!(watcher.wait(), watch(SourceState::Absent, 1));
        fs::remove_dir_all(events.path()).unwrap();
        let _successor = toy_stream(events.path());

        assert_eq!(watcher.wait(), watch(SourceState::Live, 2));
    }

    #[test]
    fn a_stream_created_while_the_watcher_waits_is_seen_as_live() {
        let events = Events::new("attach-on-create");
        let mut watcher = toy_watcher(&events);
        assert_eq!(watcher.refresh(), watch(SourceState::Absent, 0));
        let _stream = toy_stream(events.path());
        assert_eq!(watcher.wait(), watch(SourceState::Live, 1));
    }

    #[test]
    fn a_watcher_started_before_the_event_system_exists_still_sees_the_stream() {
        let events = Events::new("before-system");
        let missing = events.path().join("not-yet");
        let mut watcher = StreamWatcher::new(&missing, Toy::STREAM.as_str());
        assert_eq!(watcher.refresh(), watch(SourceState::Absent, 0));
        let _stream = toy_stream(&missing);
        assert_eq!(watcher.wait(), watch(SourceState::Live, 1));
    }

    #[test]
    fn the_death_of_the_publisher_process_is_reported_once_under_the_same_generation() {
        let events = Events::new("publisher-death");
        let mut child = fake_publisher(&events);
        let mut watcher = toy_watcher(&events);
        assert_eq!(watcher.watch(), watch(SourceState::Live, 1));
        assert_eq!(watcher.wait(), watch(SourceState::Live, 1));
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(watcher.wait(), watch(SourceState::PublisherDead, 1));
        assert_eq!(watcher.wait(), watch(SourceState::PublisherDead, 1));
    }

    #[test]
    fn a_publisher_that_is_already_dead_when_the_watcher_starts_is_dead_at_once() {
        let events = Events::new("already-dead");
        let mut child = fake_publisher(&events);
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(
            toy_watcher(&events).watch(),
            watch(SourceState::PublisherDead, 1)
        );
    }

    #[test]
    fn turning_the_policy_off_removes_the_stream_and_turning_it_on_starts_a_new_generation() {
        let events = Events::new("policy");
        let (system, _stream) = toy_stream(events.path());
        let mut watcher = toy_watcher(&events);
        assert_eq!(watcher.watch(), watch(SourceState::Live, 1));
        system.set_stream_policy("off".parse().unwrap());
        assert_eq!(watcher.wait(), watch(SourceState::Absent, 1));
        system.set_stream_policy("on".parse().unwrap());
        assert_eq!(watcher.wait(), watch(SourceState::Live, 2));
    }
}
