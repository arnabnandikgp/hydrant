mod toy;

use {
    hydrant::journal::{Ended, JournalConfig, Opened, Read, SweepStats, open},
    std::{collections::VecDeque, thread, time::Duration},
    toy::{Item, put},
};

const RECORDS: u64 = if cfg!(miri) { 3_000 } else { 500_000 };
const READERS: usize = 8;
const HELD: usize = 16;
const BUDGET: usize = 40 << 20;
const MIRI_PAYLOAD: usize = 16_000;

struct Observed {
    evictions: u64,
    holes: u64,
}

fn slow(index: usize) -> bool {
    index % 2 == 1
}

#[test]
fn seqs_strictly_increase_across_seal_holes() {
    let Opened {
        mut writer, ports, ..
    } = open::<Item>(
        JournalConfig::default()
            .with_budget(BUDGET)
            .with_ports(READERS),
    )
    .unwrap();
    let readers: Vec<_> = ports
        .into_iter()
        .enumerate()
        .map(|(index, mut port)| {
            thread::spawn(move || {
                let mut cursor = port.start();
                let (mut expected_id, mut last_seq, mut evictions, mut holes) = (0, None, 0, 0);
                let mut skipped = false;
                let mut held = VecDeque::with_capacity(HELD);
                loop {
                    match port.read(&mut cursor) {
                        Read::Record(record) => {
                            assert!(last_seq.is_none_or(|last| record.seq() > last));
                            holes += u64::from(
                                !skipped
                                    && last_seq.is_some_and(|last| record.seq() > last + 1)
                                    && toy_id(&record) == expected_id,
                            );
                            last_seq = Some(record.seq());
                            let id = toy_id(&record);
                            match skipped {
                                true => assert!(id >= expected_id),
                                false => assert_eq!(id, expected_id),
                            }
                            skipped = false;
                            expected_id = id;
                            expected_id += 1;
                            if held.len() == HELD {
                                held.pop_front();
                            }
                            held.push_back(id);
                            if slow(index) && expected_id % 32 == 0 {
                                thread::sleep(Duration::from_micros(300));
                            }
                        }
                        Read::Lapped { resume } => {
                            assert!(resume.is_some());
                            evictions += 1;
                            skipped = true;
                        }
                        Read::Idle => thread::yield_now(),
                        Read::Ended(Ended::SourceExhausted) => break,
                        Read::Ended(Ended::Shutdown) => panic!("unexpected shutdown"),
                    }
                }
                assert_eq!(expected_id, RECORDS);
                Observed { evictions, holes }
            })
        })
        .collect();
    for id in 0..RECORDS {
        let size = if cfg!(miri) {
            MIRI_PAYLOAD
        } else {
            (id % 40) as usize
        };
        put(&mut writer, id / 100, id, size);
        if id % 64 == 0 {
            writer.end_sweep(SweepStats::default());
        }
    }
    writer.close(Ended::SourceExhausted);
    let observed: Vec<_> = readers.into_iter().map(|r| r.join().unwrap()).collect();
    assert!(
        (0..READERS)
            .filter(|&i| slow(i))
            .all(|i| observed[i].evictions > 0)
    );
    assert!(cfg!(miri) || observed.iter().all(|reader| reader.holes > 0));
}

fn toy_id(record: &hydrant::journal::RecordRef<'_, Item>) -> u64 {
    match record.kind() {
        hydrant::journal::KindRef::Event(event) => event.meta.id,
        hydrant::journal::KindRef::Gap { .. } => panic!("no gaps expected"),
    }
}
