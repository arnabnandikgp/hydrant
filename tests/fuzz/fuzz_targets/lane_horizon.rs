#![no_main]

use {
    hydrant::{
        journal::{Cause, Observer, Opened, SweepStats, Writer},
        ring::{
            Cell, Delivery, Lanes, Origin, Publishable, encode_chunks,
            toy::{WideHeader, WideMeta, WideToy, open_wide},
        },
    },
    libfuzzer_sys::fuzz_target,
};

const WORD: usize = 8;
const LANES: usize = 4;
const KEYS: u8 = 3;
const MAX_CHUNKS_PER_UPDATE: usize = 4;

struct Input<'a>(&'a [u8]);

impl Input<'_> {
    fn byte(&mut self) -> u8 {
        let (first, rest) = self.0.split_first().unwrap_or((&0, &[]));
        self.0 = rest;
        *first
    }

    fn word(&mut self) -> u64 {
        let mut word = [0; WORD];
        let (taken, rest) = self.0.split_at(WORD.min(self.0.len()));
        word[..taken.len()].copy_from_slice(taken);
        self.0 = rest;
        u64::from_le_bytes(word)
    }

    fn lane(&mut self) -> usize {
        usize::from(self.byte()) % LANES
    }
}

struct Run {
    lanes: Lanes<WideToy>,
    writer: Writer<WideMeta>,
    observer: Observer<WideMeta>,
    anchor: u64,
    seqs: [u64; LANES],
    horizon: u64,
    floor: Option<u64>,
    fed: u64,
}

impl Run {
    fn new() -> Self {
        let Opened {
            writer, observer, ..
        } = open_wide();
        Self {
            lanes: Lanes::new(LANES),
            writer,
            observer,
            anchor: 0,
            seqs: [0; LANES],
            horizon: 0,
            floor: None,
            fed: 0,
        }
    }

    // a byte names a position within 128 of the anchor either way, and the anchor starts at zero: one byte reaches both ends of the positions
    fn near(&self, input: &mut Input) -> u64 {
        self.anchor
            .wrapping_add_signed(i64::from(input.byte() as i8))
    }

    fn accept(&mut self, lane: usize, bytes: &[u8]) {
        self.fed += 1;
        self.lanes
            .accept(lane, Cell::decode(bytes), &mut self.writer);
    }

    // a draft whose segment was evicted while it was held is committed as a gap, so only an event that was appended is looked for under the horizon
    fn drain(&mut self) {
        while let Some(delivery) = self.lanes.pop() {
            let position = match &delivery {
                Delivery::Update { output, .. } => output.position(),
                Delivery::Gap(..) => 0,
            };
            let appended = self.writer.stats().appended;
            delivery.commit(&mut self.writer);
            let stats = self.writer.stats();
            assert!(
                stats.appended == appended || position <= stats.horizon,
                "an event was appended past the horizon"
            );
        }
    }

    fn check(&mut self) {
        let horizon = self.writer.stats().horizon;
        assert!(self.horizon <= horizon, "the horizon moved back");
        self.horizon = horizon;
        let floor = self.observer.complete_from();
        assert!(self.floor <= floor, "the replay floor moved back");
        self.floor = floor;
    }

    fn update(&mut self, input: &mut Input) {
        let lane = input.lane();
        let header = WideHeader {
            key: input.byte() % KEYS,
            version: self.near(input),
        };
        let chunks = usize::from(input.byte()) % MAX_CHUNKS_PER_UPDATE + 1;
        let origin = Origin {
            nonce: u32::from(input.byte()),
            seq: u64::from(input.byte()),
            horizon: self.near(input),
        };
        let stamp = u64::from(input.byte());
        let data = vec![input.byte(); chunks * WideToy::CHUNK_CAPACITY];
        let cells = encode_chunks::<WideToy>(&header, &data, origin, stamp);
        let skipped = usize::from(input.byte()) % (chunks + 1);
        for (index, cell) in cells.iter().enumerate() {
            if index != skipped {
                self.accept(lane, cell);
            }
        }
    }

    // as many whole updates as it takes to fill the journal's few segments and evict, from a publisher that loses none: each is committed before the next unless an older update withholds it
    fn flood(&mut self, input: &mut Input) {
        let lane = input.lane();
        let header = WideHeader {
            key: input.byte() % KEYS,
            version: self.near(input),
        };
        let data = [0; WideToy::CHUNK_CAPACITY];
        for _ in 0..input.byte() {
            self.seqs[lane] += 1;
            let origin = Origin {
                nonce: u32::MAX,
                seq: self.seqs[lane],
                horizon: header.version,
            };
            for cell in encode_chunks::<WideToy>(&header, &data, origin, 0) {
                self.accept(lane, &cell);
            }
            self.lanes.idle();
            self.drain();
        }
    }

    fn close(&mut self, input: &mut Input) {
        match input.byte() % 2 {
            0 => self.lanes.finish(&mut self.writer),
            _ => self.lanes.close_with(Cause::Reconnected, &mut self.writer),
        }
    }
}

fuzz_target!(|bytes: &[u8]| {
    let mut input = Input(bytes);
    let mut run = Run::new();
    while !input.0.is_empty() {
        match input.byte() % 8 {
            0 | 1 => run.update(&mut input),
            2 => run.flood(&mut input),
            3 => {
                let lane = input.lane();
                run.accept(lane, &[]);
            }
            4 => run.lanes.idle(),
            5 => run.drain(),
            6 => run.close(&mut input),
            _ => match input.byte() % 2 {
                0 => run.anchor = input.word(),
                _ => run.writer.end_sweep(SweepStats::default()),
            },
        }
        run.check();
    }
    run.lanes.finish(&mut run.writer);
    run.drain();
    run.check();
    assert_eq!(run.lanes.cells(), run.fed);
});
