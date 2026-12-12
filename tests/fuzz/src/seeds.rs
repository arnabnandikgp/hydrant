use {
    agave_event_system::wincode::serialize,
    hydrant::ring::{
        Origin, Publishable, encode_chunks,
        toy::{Toy, ToyHeader},
    },
    std::{env, fs, path::Path},
};

fn write(root: &Path, target: &str, name: &str, bytes: &[u8]) {
    let directory = root.join(target);
    fs::create_dir_all(&directory).unwrap();
    fs::write(directory.join(name), bytes).unwrap();
}

fn cells(key: u8, version: u32, chunks: usize, nonce: u32) -> Vec<Vec<u8>> {
    let data: Vec<u8> = (0..chunks * Toy::CHUNK_CAPACITY)
        .map(|index| index as u8)
        .collect();
    let origin = Origin {
        nonce,
        seq: 0,
        horizon: 0,
    };
    encode_chunks::<Toy>(&ToyHeader { key, version }, &data, origin, 0)
}

fn capture(records: &[(u64, u32, &[u8])]) -> Vec<u8> {
    let mut bytes = b"AUSCAP5\0".to_vec();
    bytes.extend(4096u32.to_le_bytes());
    bytes.extend([0; 4]);
    for (received_at, lane, encoded) in records {
        bytes.extend(received_at.to_le_bytes());
        bytes.extend(lane.to_le_bytes());
        bytes.extend((encoded.len() as u32).to_le_bytes());
        bytes.extend(*encoded);
    }
    bytes
}

fn lock(queue: u64, stage: u64, padding: usize) -> Vec<u8> {
    let mut bytes = [queue.to_le_bytes(), stage.to_le_bytes()].concat();
    bytes.resize(16 + padding, 0);
    bytes
}

fn owned_lock(queue: u64, stage: u64, owner: u64, padding: usize) -> Vec<u8> {
    let mut bytes = [queue.to_le_bytes(), stage.to_le_bytes(), owner.to_le_bytes()].concat();
    bytes.resize(24 + padding, 0);
    bytes
}

fn main() {
    let root = env::args().nth(1).expect("a corpus directory");
    let root = Path::new(&root);

    for (index, cell) in cells(1, 1, 1, 1)
        .into_iter()
        .chain(cells(2, 5, 3, 2))
        .enumerate()
    {
        write(root, "cell_decode", &format!("cell-{index}"), &cell);
    }
    let torn = serialize(&(1u8, 7u32, 9u32, 0u64, 0u64, 0u64, 3u32, 2u32, vec![0u8; 4])).unwrap();
    write(root, "cell_decode", "index-outside-count", &torn);

    let lane_ops: [(&str, &[u8]); 9] = [
        ("single", &[1, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 5]),
        ("multi-chunk", &[1, 1, 2, 5, 2, 0, 0, 0, 0, 2, 0, 0, 5]),
        ("skipped-chunk", &[1, 0, 1, 3, 3, 0, 0, 0, 0, 2, 1, 1, 4, 5]),
        (
            "head-over-the-bound",
            &[0, 0, 1, 7, 1, 0, 0, 0, 0, 0, 0, 255, 4, 4, 5],
        ),
        (
            "two-lanes-one-key",
            &[
                1, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 2, 2, 0, 0, 0, 0, 0, 0, 0, 5,
            ],
        ),
        ("reconnect", &[1, 0, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 6, 1, 5]),
        (
            "raw-cells-cut-as-published",
            &[
                0, 0, 1, 7, 1, 0, 0, 0, 0, 2, 128, 0, 0, 1, 7, 1, 0, 0, 0, 1, 2, 3, 5,
            ],
        ),
        (
            "chunks-without-data",
            &[
                0, 0, 1, 7, 1, 0, 0, 0, 0, 3, 0, 0, 0, 1, 7, 1, 0, 0, 0, 1, 3, 0, 0, 0, 1, 7, 1, 0,
                0, 0, 2, 3, 0, 5,
            ],
        ),
        (
            "short-chunk-before-the-last",
            &[
                0, 0, 1, 7, 1, 0, 0, 0, 0, 3, 128, 0, 0, 1, 7, 1, 0, 0, 0, 1, 3, 5, 0, 0, 1, 7, 1,
                0, 0, 0, 2, 3, 1, 5,
            ],
        ),
    ];
    for (name, ops) in lane_ops {
        write(root, "lane_assembly", name, ops);
    }

    let largest = [0, 0, 1, 255, 0, 1, 0, 255, 0, 0, 1, 4, 5];
    let next_to_largest = [0, 0, 1, 254, 0, 1, 0, 254, 0, 0, 1, 4, 5];
    let (tear, reconnect, flood) = ([3, 0, 5], [6, 1, 5], [2, 0, 1, 255, 200]);
    let withheld = [0, 0, 0, 0, 3, 1, 0, 0, 0, 0, 3, 2, 1, 0, 1, 180, 3, 0];
    let horizon_ops: [(&str, Vec<u8>); 7] = [
        (
            "finding-2-held-draft-relocated-into-its-own-segment",
            withheld.to_vec(),
        ),
        (
            "generation-started-at-the-largest-position",
            [&largest[..], &reconnect].concat(),
        ),
        (
            "first-event-after-a-tear-at-the-largest-position",
            [&tear[..], &largest].concat(),
        ),
        (
            "tear-at-the-largest-position",
            [&largest[..], &tear].concat(),
        ),
        ("evicted-at-the-largest-position", flood.to_vec()),
        (
            "generation-started-next-to-the-largest-position",
            [&next_to_largest[..], &reconnect, &tear, &reconnect].concat(),
        ),
        (
            "anchored-in-the-middle",
            [&[7, 0, 0, 0, 0, 128, 0, 0, 0, 0][..], &largest, &flood].concat(),
        ),
    ];
    for (name, ops) in horizon_ops {
        write(root, "lane_horizon", name, &ops);
    }

    let one = &cells(1, 1, 1, 1)[0];
    write(
        root,
        "capture_reader",
        "one-record",
        &capture(&[(1, 0, one)]),
    );
    write(
        root,
        "capture_reader",
        "two-records",
        &capture(&[(1, 0, one), (2, 1, one)]),
    );
    write(root, "capture_reader", "empty", &capture(&[]));
    write(
        root,
        "capture_reader",
        "oversized",
        &capture(&[(1, 0, &[0; 5000])]),
    );

    for (name, queue, file) in [
        ("attached", 1, lock(1, 0, 0)),
        ("attaching", 1, lock(1, u64::MAX, 0)),
        ("other-queue", 2, lock(1, 0, 0)),
        ("unknown-stage", 1, lock(1, 3, 0)),
        ("padded", 1, lock(1, 0, 40)),
        ("short", 1, vec![1, 0, 0]),
        ("owned-attached", 1, owned_lock(1, 0, 2 << 32 | 0x5eed, 0)),
        ("owned-attaching", 1, owned_lock(1, u64::MAX, 2 << 32 | 0x5eed, 0)),
        ("owned-padded", 1, owned_lock(1, 0, 2 << 32 | 0x5eed, 40)),
        ("owned-other-format", 1, owned_lock(1, 0, 3 << 32 | 0x5eed, 0)),
        ("owned-no-tag", 1, owned_lock(1, 0, 2 << 32, 0)),
    ] {
        let mut input = u64::to_le_bytes(queue).to_vec();
        input.extend(file);
        write(root, "reader_lock", name, &input);
    }

    let follower_ops: [(&str, &[u8]); 12] = [
        ("few-from-the-start", &[0, 2, 1, 3, 15]),
        ("few-from-the-head", &[0, 2, 0, 3, 1, 6]),
        ("wrapped-from-the-start", &[1, 2, 1, 3, 15, 3, 15]),
        ("closed", &[2, 2, 1, 3, 15]),
        ("large", &[3, 2, 1, 3, 2, 5, 0, 0, 16, 0]),
        ("seek", &[0, 2, 0, 4, 3, 0, 0, 0, 0, 0, 0, 0, 3, 15]),
        (
            "wrong-magic",
            &[0, 0, 0, 0, 0, 7, 9, 9, 9, 9, 9, 9, 9, 9, 2, 1],
        ),
        (
            "record-tag-outside-its-enum",
            &[0, 0, 4, 16, 0, 3, 99, 0, 0, 0, 0, 0, 0, 0, 2, 1, 3, 15],
        ),
        (
            "payload-longer-than-its-segment",
            &[
                0, 0, 4, 28, 0, 3, 255, 255, 255, 255, 0, 0, 0, 0, 2, 1, 3, 15,
            ],
        ),
        (
            "segment-taken-while-it-is-read",
            &[1, 2, 1, 1, 3, 3, 0, 0, 7, 7, 7, 7, 7, 7, 7, 7, 7, 3, 15],
        ),
        (
            "tail-past-the-head",
            &[
                1, 0, 0, 192, 0, 7, 255, 255, 255, 255, 255, 255, 255, 255, 2, 1, 3, 15,
            ],
        ),
        (
            "large-word-outside-the-area",
            &[3, 0, 4, 32, 0, 7, 0, 0, 0, 0, 0, 0, 0, 1, 2, 1, 3, 2],
        ),
    ];
    for (name, ops) in follower_ops {
        write(root, "journal_follower", name, ops);
    }

    let empty = [8, 8, 8];
    let requests: [(&str, Vec<u8>); 4] = [
        ("empty-request", vec![]),
        ("ping", vec![0x2a, 0x02, 0x08, 0x07]),
        (
            "one-account-filter",
            vec![
                0x0a, 0x0c, 0x0a, 0x01, b'a', 0x12, 0x07, 0x0a, 0x05, b'x', b'y', b'z', b'w', b'v',
            ],
        ),
        ("data-slice", vec![0x22, 0x04, 0x08, 0x00, 0x10, 0x10]),
    ];
    for (name, request) in requests {
        write(
            root,
            "subscribe_request",
            name,
            &[&empty[..], &request].concat(),
        );
    }
}
