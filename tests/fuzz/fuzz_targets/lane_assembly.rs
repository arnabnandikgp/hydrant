#![no_main]

use {
    agave_event_system::wincode::serialize,
    hydrant::{
        journal::{Cause, JournalConfig, Writer, open},
        ring::{
            Cell, Delivery, Lanes, Origin, Publishable, encode_chunks,
            toy::{Toy, ToyHeader, ToyMeta},
        },
    },
    libfuzzer_sys::fuzz_target,
    std::{cell::RefCell, collections::HashSet},
};

const JOURNAL_BUDGET: usize = 64 << 20;

const LANES: usize = 4;
const KEYS: u8 = 3;
const MAX_CHUNKS_PER_UPDATE: usize = 4;
const AT_MAX_CHUNKS: u8 = 254;
const OVER_MAX_CHUNKS: u8 = 255;
const MAX_GARBAGE: usize = 64;
// a raw cell carries a full chunk from this byte up, so that updates of several raw cells are assembled as well as torn for a short chunk
const FULL_CHUNK: u8 = 128;

thread_local! {
    static WRITER: RefCell<Writer<ToyMeta>> = RefCell::new(
        open(JournalConfig::default().with_budget(JOURNAL_BUDGET).with_ports(1))
            .expect("a journal of the production geometry")
            .writer,
    );
}

fn with_writer<R>(write: impl FnOnce(&mut Writer<ToyMeta>) -> R) -> R {
    WRITER.with_borrow_mut(write)
}

struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let (first, rest) = self.0.split_first().unwrap_or((&0, &[]));
        self.0 = rest;
        *first
    }

    fn take(&mut self, len: usize) -> &[u8] {
        let (taken, rest) = self.0.split_at(len.min(self.0.len()));
        self.0 = rest;
        taken
    }

    fn lane(&mut self) -> usize {
        usize::from(self.byte()) % LANES
    }

    fn key(&mut self) -> u8 {
        self.byte() % KEYS
    }
}

#[derive(Default)]
struct Run {
    published: HashSet<(u8, u32)>,
    fed: u64,
}

impl Run {
    fn accept(&mut self, lanes: &mut Lanes<Toy>, lane: usize, bytes: &[u8]) {
        let cell = Cell::<Toy>::decode(bytes);
        if let Ok(cell) = &cell {
            if cell.index() == 0 {
                self.published
                    .insert((cell.header().key, cell.header().version));
            }
        }
        self.fed += 1;
        with_writer(|writer| lanes.accept(lane, cell, writer));
    }

    fn drain(&self, lanes: &mut Lanes<Toy>) {
        with_writer(|writer| {
            for delivery in lanes.drain() {
                if let Delivery::Update { output, .. } = &delivery {
                    let meta = output.meta();
                    assert!(
                        self.published.contains(&(meta.key, meta.version)),
                        "an update nobody published was handed out"
                    );
                }
                delivery.commit(writer);
            }
        });
    }

    fn raw_cell(&mut self, lanes: &mut Lanes<Toy>, input: &mut Input) {
        let lane = input.lane();
        let key = input.key();
        let version = u32::from(input.byte());
        let nonce = u32::from(input.byte());
        let (seq, horizon, stamp) = (
            u64::from(input.byte()),
            u64::from(input.byte()),
            u64::from(input.byte()),
        );
        let index = u32::from(input.byte() % 8);
        let count = match input.byte() {
            AT_MAX_CHUNKS => Toy::MAX_CHUNKS,
            OVER_MAX_CHUNKS => Toy::MAX_CHUNKS + 1,
            count => u32::from(count % 8),
        };
        let data = match input.byte() {
            full if full >= FULL_CHUNK => vec![0u8; Toy::CHUNK_CAPACITY],
            short => vec![0u8; usize::from(short % 8)],
        };
        let bytes = serialize(&(key, version, nonce, seq, horizon, stamp, index, count, data))
            .expect("a cell of fixed fields serialises");
        self.accept(lanes, lane, &bytes);
    }

    fn garbage(&mut self, lanes: &mut Lanes<Toy>, input: &mut Input) {
        let lane = input.lane();
        let len = usize::from(input.byte()) % MAX_GARBAGE;
        let bytes = input.take(len).to_vec();
        self.accept(lanes, lane, &bytes);
    }

    fn update(&mut self, lanes: &mut Lanes<Toy>, input: &mut Input) {
        let lane = input.lane();
        let header = ToyHeader {
            key: input.key(),
            version: u32::from(input.byte()),
        };
        let chunks = usize::from(input.byte()) % MAX_CHUNKS_PER_UPDATE + 1;
        let origin = Origin {
            nonce: u32::from(input.byte()),
            seq: u64::from(input.byte()),
            horizon: u64::from(input.byte()),
        };
        let stamp = u64::from(input.byte());
        let data = vec![input.byte(); chunks * Toy::CHUNK_CAPACITY];
        let cells = encode_chunks::<Toy>(&header, &data, origin, stamp);
        let (mode, skipped) = (input.byte() % 5, usize::from(input.byte()) % chunks);
        let order: Vec<(usize, usize)> = match mode {
            0 => (0..cells.len()).map(|index| (index, lane)).collect(),
            1 => (0..cells.len())
                .filter(|index| *index != skipped)
                .map(|index| (index, lane))
                .collect(),
            2 => (0..cells.len())
                .flat_map(|index| [(index, lane); 2])
                .collect(),
            3 => (0..cells.len()).rev().map(|index| (index, lane)).collect(),
            _ => (0..cells.len())
                .map(|index| (index, (lane + index) % LANES))
                .collect(),
        };
        for (index, lane) in order {
            self.accept(lanes, lane, &cells[index]);
        }
    }
}

fuzz_target!(|bytes: &[u8]| {
    let mut input = Input(bytes);
    let mut lanes = Lanes::<Toy>::new(LANES);
    let mut run = Run::default();
    while !input.0.is_empty() {
        match input.byte() % 7 {
            0 => run.raw_cell(&mut lanes, &mut input),
            1 | 2 => run.update(&mut lanes, &mut input),
            3 => run.garbage(&mut lanes, &mut input),
            4 => lanes.idle(),
            5 => run.drain(&mut lanes),
            _ => with_writer(|writer| match input.byte() % 2 {
                0 => lanes.finish(writer),
                _ => lanes.close_with(Cause::Reconnected, writer),
            }),
        }
    }
    with_writer(|writer| lanes.finish(writer));
    run.drain(&mut lanes);
    assert_eq!(lanes.cells(), run.fed);
});
