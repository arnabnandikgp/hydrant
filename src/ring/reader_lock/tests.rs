use {
    super::*,
    crate::ring::toy::{ScratchDir, without_forks},
    std::fs,
};

const STREAM: &str = "toy.stream";
const QUEUE: &str = "queue-1";

fn acquire(directory: &ScratchDir) -> Result<ReaderLock, LockError> {
    ReaderLock::acquire(&directory.path, STREAM)
}

#[test]
fn a_second_holder_is_refused_until_the_first_one_is_gone() {
    without_forks(|| {
        let directory = ScratchDir::new("lock-exclusive");
        let first = acquire(&directory).unwrap();
        assert!(matches!(acquire(&directory), Err(LockError::Held)));
        drop(first);
        assert!(acquire(&directory).is_ok());
    });
}

#[test]
fn a_missing_state_directory_is_created_and_one_that_cannot_be_is_an_io_error() {
    let directory = ScratchDir::new("lock-missing");
    assert!(ReaderLock::acquire(&directory.path.join("absent"), STREAM).is_ok());
    fs::write(directory.path.join("file"), b"").unwrap();
    let result = ReaderLock::acquire(&directory.path.join("file"), STREAM);
    assert!(matches!(result, Err(LockError::Io(_))));
}

fn attaching(queue: u64) -> Record {
    Record {
        queue,
        stage: Stage::Attaching,
    }
}

fn attached(queue: u64) -> Record {
    Record {
        queue,
        stage: Stage::Attached,
    }
}

fn leave(directory: &ScratchDir, record: &Record) {
    leave_bytes(directory, &record.encode_over(0));
}

fn leave_bytes(directory: &ScratchDir, bytes: &[u8]) {
    fs::write(path_of(&directory.path, STREAM), bytes).unwrap();
}

fn raw(directory: &ScratchDir) -> Vec<u8> {
    fs::read(path_of(&directory.path, STREAM)).unwrap()
}

fn on_disk(directory: &ScratchDir) -> Option<Record> {
    Record::decode(&raw(directory))
}

fn begin(lock: &mut ReaderLock, queue: &str) -> Inheritance {
    lock.begin_attach(OsStr::new(queue)).unwrap()
}

#[test]
fn a_fresh_lock_inherits_nothing_and_writes_its_intent_before_it_connects() {
    let directory = ScratchDir::new("lock-fresh");
    let mut lock = acquire(&directory).unwrap();

    assert_eq!(begin(&mut lock, QUEUE), Inheritance::Nothing);

    assert_eq!(on_disk(&directory), Some(attaching(1)));
}

#[test]
fn an_attached_record_of_the_same_queue_is_inherited_once_and_left_in_place() {
    let directory = ScratchDir::new("lock-inherit");
    leave(&directory, &attached(1));
    let mut next = acquire(&directory).unwrap();

    assert_eq!(begin(&mut next, QUEUE), Inheritance::Attached);
    assert_eq!(on_disk(&directory), Some(attached(1)));
    assert_eq!(begin(&mut next, QUEUE), Inheritance::Nothing);
}

#[test]
fn an_attached_record_of_another_queue_is_nothing_to_inherit_and_is_replaced_by_the_intent() {
    let directory = ScratchDir::new("lock-stale");
    leave(&directory, &attached(1));
    let mut next = acquire(&directory).unwrap();

    assert_eq!(begin(&mut next, "queue-2"), Inheritance::Nothing);

    assert_eq!(on_disk(&directory), Some(attaching(2)));
}

#[test]
fn an_intent_without_an_attached_record_for_the_same_queue_means_an_attach_was_interrupted() {
    let directory = ScratchDir::new("lock-interrupted");
    leave(&directory, &attaching(1));
    let mut next = acquire(&directory).unwrap();

    assert_eq!(begin(&mut next, QUEUE), Inheritance::Interrupted);

    assert_eq!(on_disk(&directory), Some(attaching(1)));
}

#[test]
fn an_intent_for_another_queue_is_nothing_to_inherit() {
    let directory = ScratchDir::new("lock-other-intent");
    leave(&directory, &attaching(1));
    let mut next = acquire(&directory).unwrap();

    assert_eq!(begin(&mut next, "queue-2"), Inheritance::Nothing);
}

#[test]
fn the_intent_is_rewritten_by_every_attempt_of_one_attach() {
    let directory = ScratchDir::new("lock-attempts");
    let mut lock = acquire(&directory).unwrap();
    begin(&mut lock, QUEUE);

    assert_eq!(begin(&mut lock, "queue-2"), Inheritance::Nothing);

    assert_eq!(on_disk(&directory), Some(attaching(2)));
}

#[test]
fn an_attached_record_replaces_the_intent_and_survives_the_release_for_the_next_holder() {
    without_forks(|| {
        let directory = ScratchDir::new("lock-clean");
        let mut first = acquire(&directory).unwrap();
        begin(&mut first, QUEUE);
        first.record_attached(OsStr::new(QUEUE)).unwrap();

        drop(first);

        assert_eq!(on_disk(&directory), Some(attached(1)));
        let mut next = acquire(&directory).unwrap();
        assert_eq!(begin(&mut next, QUEUE), Inheritance::Attached);
    });
}

#[test]
fn an_abandoned_intent_that_replaced_no_record_is_removed_and_the_next_holder_inherits_nothing() {
    without_forks(|| {
        let directory = ScratchDir::new("lock-abandon-fresh");
        let mut first = acquire(&directory).unwrap();
        begin(&mut first, QUEUE);

        first.abandon_attach().unwrap();

        assert_eq!(raw(&directory), b"");
        drop(first);
        let mut next = acquire(&directory).unwrap();
        assert_eq!(begin(&mut next, QUEUE), Inheritance::Nothing);
    });
}

#[test]
fn an_abandoned_attach_gives_back_the_record_it_inherited_or_replaced() {
    for (left, inheritance) in [
        (attaching(1), Inheritance::Interrupted),
        (attached(1), Inheritance::Attached),
    ] {
        let directory = ScratchDir::new("lock-abandon-inherited");
        leave(&directory, &left);
        let mut lock = acquire(&directory).unwrap();

        assert_eq!(begin(&mut lock, "queue-2"), Inheritance::Nothing);
        lock.abandon_attach().unwrap();
        assert_eq!(on_disk(&directory), Some(left));
        assert_eq!(begin(&mut lock, QUEUE), inheritance);
        lock.abandon_attach().unwrap();

        assert_eq!(begin(&mut lock, QUEUE), inheritance);
    }
}

#[test]
fn an_attach_abandoned_after_one_that_was_not_removes_its_intent() {
    let directory = ScratchDir::new("lock-abandon-later");
    leave(&directory, &attached(1));
    let mut lock = acquire(&directory).unwrap();
    begin(&mut lock, QUEUE);
    begin(&mut lock, QUEUE);

    lock.abandon_attach().unwrap();

    assert_eq!(raw(&directory), b"");
}

#[test]
fn every_record_has_the_same_width() {
    for record in [attaching(0), attached(0), attached(u64::MAX)] {
        assert_eq!(record.encode_over(0).len(), RECORD_LEN);
    }
}

#[test]
fn a_later_record_replaces_the_earlier_one_in_a_single_write_without_truncating() {
    let directory = ScratchDir::new("lock-replace");
    let mut lock = acquire(&directory).unwrap();
    lock.record_attached(OsStr::new(QUEUE)).unwrap();

    lock.record_attached(OsStr::new("queue-2")).unwrap();

    assert_eq!(raw(&directory), attached(2).encode_over(0));
}

#[test]
fn a_record_overwrites_every_byte_of_a_longer_earlier_one() {
    let directory = ScratchDir::new("lock-longer");
    leave_bytes(&directory, &[0xff; 3 * RECORD_LEN]);
    let mut lock = acquire(&directory).unwrap();

    lock.record_attached(OsStr::new(QUEUE)).unwrap();

    assert_eq!(raw(&directory).len(), 3 * RECORD_LEN);
    assert_eq!(on_disk(&directory), Some(attached(1)));
}

#[test]
fn an_unreadable_record_is_nothing_to_inherit_and_is_replaced_by_the_intent() {
    for bytes in [
        &b"not a record"[..],
        &[0; RECORD_LEN - 1],
        &[1; RECORD_LEN + 1],
    ] {
        let directory = ScratchDir::new("lock-garbage");
        leave_bytes(&directory, bytes);
        let mut lock = acquire(&directory).unwrap();

        assert_eq!(begin(&mut lock, QUEUE), Inheritance::Nothing);

        assert_eq!(on_disk(&directory), Some(attaching(1)));
    }
}

#[test]
fn an_empty_record_is_nothing_to_inherit() {
    let directory = ScratchDir::new("lock-empty");
    leave_bytes(&directory, b"");
    let mut lock = acquire(&directory).unwrap();

    assert_eq!(begin(&mut lock, QUEUE), Inheritance::Nothing);
}

#[test]
fn a_name_that_is_not_a_queue_is_an_error_and_leaves_the_record() {
    let directory = ScratchDir::new("lock-name");
    leave(&directory, &attached(1));
    let mut lock = acquire(&directory).unwrap();

    assert!(lock.begin_attach(OsStr::new("queue-x")).is_err());
    assert!(lock.record_attached(OsStr::new("other-1")).is_err());

    assert_eq!(on_disk(&directory), Some(attached(1)));
}

#[test]
fn a_record_padded_by_an_overwrite_decodes_to_the_same_record() {
    assert_eq!(
        Record::decode(&attached(1).encode_over(40)),
        Some(attached(1))
    );
    assert_eq!(
        Record::decode(&attaching(1).encode_over(0)),
        Some(attaching(1))
    );
}
