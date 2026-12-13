use {
    super::{Id, Rig, SCHEMA},
    crate::journal::follower::{
        AttachError, Follower, Why,
        geometry::{
            FILE_LEN_AT, HEADS_AT_AT, MAGIC_AT, POOL_AT, SEGMENTS_AT_AT, SHIFT_AT, TABLE_LEN_AT,
            VERSION_AT,
        },
    },
    crate::journal::header::VERSION,
};

fn poke_whole(rig: &Rig, at: usize, value: u64) {
    let region = &rig.observer.journal.layout.region;
    // SAFETY: the header word lies in the region and is aligned; nothing reads it concurrently in these tests
    unsafe { region.at(at).cast::<u64>().write(value) };
}

fn poke_half(rig: &Rig, at: usize, value: u32) {
    let region = &rig.observer.journal.layout.region;
    // SAFETY: as above, for a four-byte header word
    unsafe { region.at(at).cast::<u32>().write(value) };
}

#[test]
fn a_matching_journal_attaches_and_a_wrong_schema_or_record_size_is_a_mismatch() {
    let rig = Rig::new();

    assert!(Follower::<Id, _>::over(rig.memory(), SCHEMA).is_ok());
    assert!(matches!(
        Follower::<Id, _>::over(rig.memory(), SCHEMA + 1),
        Err(AttachError::Mismatch(Why::Schema))
    ));
    assert!(matches!(
        Follower::<[u64; 20], _>::over(rig.memory(), SCHEMA),
        Err(AttachError::Mismatch(Why::RecordSize))
    ));
}

#[test]
fn a_header_that_places_anything_outside_its_bounds_is_a_mismatch_not_a_panic() {
    let cases: [(usize, u64, bool); 8] = [
        (MAGIC_AT, 1, true),
        (VERSION_AT, u64::from(VERSION) + 1, false),
        (SHIFT_AT, 40, false),
        (POOL_AT, 0, false),
        (TABLE_LEN_AT, 3, false),
        (HEADS_AT_AT, 1 << 40, true),
        (SEGMENTS_AT_AT, 1 << 40, true),
        (FILE_LEN_AT, 4096, true),
    ];
    for (at, value, whole) in cases {
        let rig = Rig::new();
        match whole {
            true => poke_whole(&rig, at, value),
            false => poke_half(&rig, at, value as u32),
        }

        let attached = Follower::<Id, _>::over(rig.memory(), SCHEMA);

        assert!(matches!(attached, Err(AttachError::Mismatch(_))), "{at:#x}");
    }
}
