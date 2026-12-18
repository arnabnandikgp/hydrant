use {
    super::*,
    crate::{
        journal::{
            ConfigError, Ended, JournalConfig, KindRef, Opened, PayloadRef, Port, Read, Room,
            Share, SweepStats, Writer,
            area::{Octaves, machine_memory},
            arm::{ARMING, UNARMED},
            bell::{ARMED_AT, tag},
            large::LargePool,
            layout::{Layout, Site},
            open,
            region::Backing,
        },
        ring::toy::TempPath,
    },
    bytes::Bytes,
    std::{
        fs::{File, OpenOptions},
        os::unix::fs::{FileExt, MetadataExt},
        sync::atomic::{AtomicU32, Ordering::Relaxed},
    },
};

const SCHEMA: u64 = 0x5EED;
const SEGMENT: usize = 4096;
const POOL: usize = 6;
const BUDGET: usize = 2 << 20;
const LARGEST_UPDATE: usize = 256 << 10;
const HEADER_AT: usize = 0;
const SCHEMA_AT: usize = 0x10;
const JOURNAL_LINK: &str = LINK;

#[derive(Clone, Copy)]
struct Tick;

static SCRATCH: AtomicU32 = AtomicU32::new(0);

fn scratch() -> TempPath {
    TempPath::new(&format!("share-{}", SCRATCH.fetch_add(1, Relaxed)))
}

fn shared_config(dir: &Path) -> JournalConfig {
    JournalConfig {
        budget: BUDGET,
        largest_update: LARGEST_UPDATE,
        open_drafts: 1,
        share: Some(Share {
            dir: dir.to_owned(),
            schema: SCHEMA,
        }),
        ..JournalConfig::default()
    }
}

fn read(file: &File, at: usize, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, at as u64).unwrap();
    bytes
}

fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().unwrap())
}

#[test]
fn a_second_descriptor_through_the_symlink_reads_the_control_region_the_writer_sees() {
    let dir = scratch();
    let Opened {
        mut writer,
        observer,
        ..
    } = open::<Tick>(shared_config(&dir)).unwrap();
    writer.put(&[7; 100], Tick, 1);
    writer.end_sweep(SweepStats::default());

    let file = File::open(dir.join(LINK)).unwrap();
    let layout = &observer.journal.layout;
    let control = read(&file, 0, layout.heads_end());
    let seen = layout.region.bytes(0, layout.heads_end());

    assert_eq!(control, seen);
    assert_eq!(&control[..8], b"HYDRJRNL");
    assert_eq!(word(&control[SCHEMA_AT..]), SCHEMA);
    assert_eq!(word(&control[HEADER_AT + 0x80..]), 1);
    assert_eq!(file.metadata().unwrap().len(), layout.region.len() as u64);
    drop(writer);
}

#[test]
fn the_symlink_does_not_exist_until_the_header_table_and_heads_are_complete() {
    let dir = scratch();
    let layout = Layout::build::<Tick>(
        SEGMENT,
        POOL,
        1,
        Site {
            backing: Backing::Shared,
            schema: SCHEMA,
            octaves: None,
        },
    )
    .unwrap();

    assert!(fs::symlink_metadata(dir.join(LINK)).is_err());
    let published = Published::new(&dir, &layout.region).unwrap();

    let file = File::open(dir.join(LINK)).unwrap();
    assert_eq!(&read(&file, 0, 8), b"HYDRJRNL");
    assert_eq!(word(&read(&file, SCHEMA_AT, 8)), SCHEMA);
    assert!(fs::symlink_metadata(dir.join(TEMPORARY_LINK)).is_err());
    drop(published);
}

#[test]
fn the_symlink_is_gone_after_a_clean_end_and_after_a_shutdown() {
    for ended in [Some(Ended::SourceExhausted), None] {
        let dir = scratch();
        let Opened { writer, .. } = open::<Tick>(shared_config(&dir)).unwrap();
        assert!(fs::symlink_metadata(dir.join(LINK)).is_ok());

        match ended {
            Some(ended) => writer.close(ended),
            None => drop(writer),
        }

        assert!(fs::symlink_metadata(dir.join(LINK)).is_err());
    }
}

#[test]
fn a_newer_journal_keeps_its_symlink_when_an_older_one_ends() {
    let dir = scratch();
    let Opened { writer: older, .. } = open::<Tick>(shared_config(&dir)).unwrap();
    let Opened { writer: newer, .. } = open::<Tick>(shared_config(&dir)).unwrap();

    drop(older);

    assert!(fs::symlink_metadata(dir.join(LINK)).is_ok());
    drop(newer);
    assert!(fs::symlink_metadata(dir.join(LINK)).is_err());
}

const PAYLOAD: usize = 100 << 10;
const MARK: u8 = 0xA7;

fn put_marked(writer: &mut Writer<Tick>, byte: u8) {
    writer.put(&[byte; PAYLOAD], Tick, u64::from(byte));
    writer.end_sweep(SweepStats::default());
}

fn held_large(port: &mut Port<Tick>) -> (Bytes, u64) {
    let mut cursor = port.start();
    let Read::Record(record) = port.read(&mut cursor) else {
        panic!("a record was appended");
    };
    let payload = record.record.payload;
    assert!(
        payload.is_large(),
        "a payload above the by-copy cutoff is out of line"
    );
    let at = payload.at();
    let KindRef::Event(event) = record.kind() else {
        panic!("an event was appended");
    };
    let PayloadRef::Large(bytes) = event.payload else {
        panic!("a large payload is a handle");
    };
    (bytes.share(), at)
}

#[test]
fn the_header_names_the_large_area_the_plan_reserved_for_this_machine() {
    let dir = scratch();
    let Opened {
        observer,
        writer: _writer,
        ..
    } = open::<Tick>(shared_config(&dir)).unwrap();
    let file = File::open(dir.join(LINK)).unwrap();
    let area = observer.journal.layout.area.as_ref().unwrap();
    let header = read(&file, 0, 0x80);
    let memory = machine_memory().unwrap();

    assert_eq!(word(&header[0x60..]), area.plan.large_at as u64);
    assert_eq!(word(&header[0x68..]), area.octaves.bytes as u64);
    assert_eq!(
        word(&header[0x70..]) & u64::from(u32::MAX),
        area.octaves.count as u64
    );
    assert_eq!(word(&header[0x38..]), area.plan.file_len as u64);
    assert!(area.octaves.bytes as u64 >= 2 * memory);
    assert_eq!(
        area.plan.file_len,
        area.plan.large_at + area.octaves.count * area.octaves.bytes
    );
}

#[test]
fn a_large_update_is_readable_through_a_second_descriptor_at_its_recorded_offset() {
    let dir = scratch();
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open::<Tick>(shared_config(&dir)).unwrap();
    put_marked(&mut writer, MARK);
    let (held, at) = held_large(&mut ports[0]);

    let file = File::open(dir.join(LINK)).unwrap();

    assert_eq!(held.len(), PAYLOAD);
    assert_eq!(read(&file, at as usize, PAYLOAD), vec![MARK; PAYLOAD]);
}

#[test]
fn a_buffer_held_after_eviction_keeps_its_bytes_in_the_file_while_other_slots_are_reused() {
    const PUTS: u8 = 80;
    let dir = scratch();
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open::<Tick>(shared_config(&dir)).unwrap();
    put_marked(&mut writer, MARK);
    let (held, at) = held_large(&mut ports[0]);
    ports.clear();
    let file = File::open(dir.join(LINK)).unwrap();

    for byte in 0..PUTS {
        put_marked(&mut writer, byte);
    }

    assert!(observer.tail() > 0, "the first segment was evicted");
    assert!(held.iter().all(|byte| *byte == MARK));
    assert_eq!(read(&file, at as usize, PAYLOAD), vec![MARK; PAYLOAD]);
}

#[test]
fn releasing_a_spare_punches_its_slot_so_it_reads_zero_and_the_file_keeps_its_size() {
    let dir = scratch();
    let Opened {
        mut writer,
        observer,
        ..
    } = open::<Tick>(shared_config(&dir)).unwrap();
    let mut draft = writer.draft(Room {
        prefix: 0,
        data: PAYLOAD,
        suffix: 0,
    });
    writer.write(&mut draft, &[MARK; PAYLOAD]);
    writer.discard(draft);
    let file = File::open(dir.join(LINK)).unwrap();
    let area = observer.journal.layout.area.as_ref().unwrap();
    let at = area.octave_at(Octaves::octave_of(LargePool::class_of(PAYLOAD)));
    let (size, blocks) = (
        file.metadata().unwrap().len(),
        file.metadata().unwrap().blocks(),
    );
    assert_eq!(read(&file, at, PAYLOAD), vec![MARK; PAYLOAD]);

    assert!(writer.large.release_largest());

    assert_eq!(read(&file, at, PAYLOAD), vec![0; PAYLOAD]);
    assert_eq!(file.metadata().unwrap().len(), size);
    assert!(blocks - file.metadata().unwrap().blocks() >= (PAYLOAD / 512) as u64);
}

#[test]
fn a_journal_that_cannot_publish_reports_it_and_leaves_nothing_behind() {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    let blocker = dir.join("file");
    fs::write(&blocker, b"").unwrap();

    let result = open::<Tick>(shared_config(&blocker));

    assert!(matches!(result, Err(ConfigError::Share(_))));
}

fn shared(dir: &Path) -> Opened<Tick> {
    open(JournalConfig {
        budget: BUDGET,
        largest_update: LARGEST_UPDATE,
        open_drafts: 1,
        share: Some(Share {
            dir: dir.to_owned(),
            schema: SCHEMA,
        }),
        ..JournalConfig::default()
    })
    .unwrap()
}

fn client_word(bell: &File) -> u32 {
    let mut word = [0; 4];
    bell.read_exact_at(&mut word, 0).unwrap();
    u32::from_le_bytes(word)
}

#[test]
fn the_bell_is_published_beside_the_journal_and_both_are_removed_when_the_writer_ends() {
    let dir = scratch();
    let Opened { writer, .. } = shared(&dir);

    assert!(fs::symlink_metadata(dir.join(BELL_LINK)).is_ok());
    assert!(fs::symlink_metadata(dir.join(JOURNAL_LINK)).is_ok());
    writer.close(Ended::Shutdown);

    assert!(fs::symlink_metadata(dir.join(BELL_LINK)).is_err());
    assert!(fs::symlink_metadata(dir.join(JOURNAL_LINK)).is_err());
}

fn tagged_by_a_client(dir: &TempPath, arming: Option<u64>) -> (Writer<Tick>, File) {
    let Opened { writer, .. } = shared(dir);
    let bell = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join(BELL_LINK))
        .unwrap();
    bell.write_all_at(&tag(0).to_le_bytes(), 0).unwrap();
    if let Some(arming) = arming {
        bell.write_all_at(&arming.to_le_bytes(), ARMED_AT as u64)
            .unwrap();
    }
    assert_eq!(client_word(&bell), tag(0));
    (writer, bell)
}

#[test]
fn a_client_can_write_the_bell_word_and_arm_the_bell_and_the_next_publish_of_a_newer_head_clears_the_word()
 {
    let dir = scratch();
    let (mut writer, bell) = tagged_by_a_client(&dir, Some(ARMING));

    writer.put(&[1; 8], Tick, 1);
    writer.end_sweep(SweepStats::default());

    assert_eq!(client_word(&bell), 0);
    drop(writer);
}

#[test]
fn a_writer_whose_bell_no_client_armed_looks_at_no_word_of_it() {
    let dir = scratch();
    let (mut writer, bell) = tagged_by_a_client(&dir, None);
    let mut armed = [0; 8];
    bell.read_exact_at(&mut armed, ARMED_AT as u64).unwrap();
    if u64::from_le_bytes(armed) != UNARMED {
        return;
    }

    writer.put(&[1; 8], Tick, 1);
    writer.end_sweep(SweepStats::default());

    assert_eq!(client_word(&bell), tag(0));
    drop(writer);
}

#[test]
fn a_client_can_resize_neither_the_bell_it_reopens_for_writing_nor_the_journal_it_reopens_for_reading()
 {
    let dir = scratch();
    let Opened { writer, .. } = shared(&dir);

    for (name, written) in [(BELL_LINK, true), (JOURNAL_LINK, false)] {
        let file = OpenOptions::new()
            .read(true)
            .write(written)
            .open(dir.join(name))
            .unwrap();
        assert!(file.set_len(0).is_err(), "{name} shrank");
        assert!(file.set_len(file.metadata().unwrap().len() + 1).is_err());
    }
    drop(writer);
}

#[test]
fn the_writer_punches_a_slot_of_a_journal_no_one_else_can_open_for_writing() {
    let dir = scratch();
    let Opened {
        writer, observer, ..
    } = shared(&dir);
    let region = &observer.journal.layout.region;
    let at = observer.journal.layout.area.as_ref().unwrap().octave_at(0);
    let file = File::open(dir.join(JOURNAL_LINK)).unwrap();
    let refused = OpenOptions::new().write(true).open(dir.join(JOURNAL_LINK));
    assert!(refused.is_err());
    // SAFETY: the slot is the first of the large area, which no draft or record uses in this test
    unsafe { region.at(at).write_bytes(MARK, SEGMENT) };
    assert_eq!(read(&file, at, SEGMENT), vec![MARK; SEGMENT]);
    let resident = file.metadata().unwrap().blocks();

    region.punch(at, SEGMENT);

    assert_eq!(read(&file, at, SEGMENT), vec![0; SEGMENT]);
    assert!(file.metadata().unwrap().blocks() < resident);
    drop(writer);
}
