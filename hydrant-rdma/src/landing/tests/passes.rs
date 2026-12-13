//! Measures what the passes over a frame cost each side, cold and hot.
//!
//! It runs only when asked, on a quiet machine and pinned to one core:
//!
//! ```text
//! HYDRANT_RDMA_MEASURE=1 taskset -c 5 cargo test -p hydrant-rdma --release --lib passes -- --ignored --nocapture
//! ```
//!
//! Cold walks a ring far larger than the caches from one end to the other, as a reader walks its own, so no frame is in a cache when it is reached. Hot reads the same frame every time.

use {
    super::super::{
        Key, Shape,
        fanout::CHUNK,
        frame::{BODY_AT, Kind, LINE, TRAILER},
        region::Region,
        stream::Stream,
        sum::{Seed, words},
    },
    hydrant::racy::atomic_copy_relaxed,
    std::{
        env,
        hint::black_box,
        mem::MaybeUninit,
        time::{Duration, Instant},
    },
};

const MEASURE: &str = "HYDRANT_RDMA_MEASURE";
const RING: usize = 1 << 30;
const STAGING: usize = 4 << 20;
const FRAMES: [usize; 3] = [1 << 10, 64 << 10, 1 << 20];
const HEAD: usize = 56;
const RUNS: usize = 7;
const BLOCK: usize = 4 << 10;
const FILL_STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;

struct Bench {
    ring: Region,
    seed: Seed,
    own: Box<[u8]>,
    out: Vec<u8>,
    staging: Box<[u8]>,
    stream: Stream<Box<[u8]>>,
}

impl Bench {
    fn new() -> Self {
        let ring = Region::zeroed(RING).unwrap();
        let words = ring.ring_at().as_ptr().cast::<u64>();
        for word in 0..RING / size_of::<u64>() {
            // SAFETY: the word lies inside the ring this function just mapped, which nothing else reaches yet
            unsafe {
                words
                    .add(word)
                    .write((word as u64).wrapping_mul(FILL_STRIDE))
            };
        }
        let largest = FRAMES[FRAMES.len() - 1];
        Self {
            ring,
            seed: Seed::of(Key::random()),
            own: vec![0; largest].into_boxed_slice(),
            out: Vec::with_capacity(largest),
            staging: vec![0; STAGING].into_boxed_slice(),
            stream: Stream::new(
                vec![0; STAGING].into_boxed_slice(),
                Shape::new(STAGING, largest).unwrap(),
                Key::random(),
            ),
        }
    }

    fn ring(&self, at: usize, len: usize) -> &[u8] {
        // SAFETY: the range is inside the ring, which nothing writes after `new`
        unsafe { std::slice::from_raw_parts(self.ring.ring_at().as_ptr().add(at), len) }
    }

    /// The reader before the audit: one plain copy of the payload from the ring to the caller.
    fn plain_copy(&mut self, at: usize, frame: usize) -> u64 {
        let len = frame - HEAD - TRAILER;
        let payload = self.ring(at + HEAD, len).as_ptr();
        // SAFETY: `out` holds the largest frame, and the ring range does not overlap it
        unsafe {
            std::ptr::copy_nonoverlapping(payload, self.out.as_mut_ptr(), len);
            self.out.set_len(len);
        }
        u64::from(self.out[0])
    }

    /// The reader as first merged: a copy by single loads to its own buffer, a sum over that, a copy to the caller.
    fn three_passes(&mut self, at: usize, frame: usize) -> u64 {
        let own = self.own.as_mut_ptr().cast::<MaybeUninit<u8>>();
        // SAFETY: the frame is inside the ring and `own` holds the largest frame
        unsafe { atomic_copy_relaxed(self.ring.ring_at().as_ptr().add(at), own, frame) };
        let sum = self.seed.sum_of(&self.own[..frame]);
        self.out.clear();
        self.out.extend_from_slice(&self.own[HEAD..frame - TRAILER]);
        sum ^ u64::from(self.out[0])
    }

    fn fused(&mut self, at: usize, frame: usize) -> u64 {
        self.ring
            .copy_summed(at, &mut self.own[..frame], self.seed.sum())
    }

    fn fused_then_copy(&mut self, at: usize, frame: usize) -> u64 {
        let sum = self.fused(at, frame);
        self.out.clear();
        self.out.extend_from_slice(&self.own[HEAD..frame - TRAILER]);
        sum ^ u64::from(self.out[0])
    }

    fn fused_and_lent(&mut self, at: usize, frame: usize) -> u64 {
        let sum = self.fused(at, frame);
        sum ^ u64::from(black_box(&self.own[HEAD..frame - TRAILER])[0])
    }

    /// A lending reader: a sum over the ring where it lies, and no copy.
    fn summed_in_place(&mut self, at: usize, frame: usize) -> u64 {
        let last = at + frame - LINE;
        let mut sum = self.seed.sum();
        for line in (at..last).step_by(LINE) {
            sum.line(self.ring.line(line));
        }
        sum.close(self.ring.line(last))
    }

    fn staged(&self, at: usize, frame: usize) -> usize {
        at % (STAGING - frame + LINE) / LINE * LINE
    }

    /// The exporter before the audit: the payload copied into staging and nothing else.
    fn staged_unsummed(&mut self, at: usize, frame: usize) -> u64 {
        self.staged_in_blocks(at, frame, usize::MAX, false)
    }

    fn staged_then_summed_by_block(&mut self, at: usize, frame: usize) -> u64 {
        self.staged_in_blocks(at, frame, BLOCK, true)
    }

    /// Copies the payload from the ring, standing in for a journal, into staging `block` bytes at a time, and sums each line once it is whole.
    fn staged_in_blocks(&mut self, at: usize, frame: usize, block: usize, summing: bool) -> u64 {
        let to = self.staged(at, frame);
        let payload = frame - HEAD - TRAILER;
        let (mut sum, mut summed) = (self.seed.sum(), 0);
        for from in (0..payload).step_by(block.min(payload)) {
            let len = block.min(payload - from);
            let out = self.staging[to + HEAD + from..][..len].as_mut_ptr();
            // SAFETY: the source range is inside the ring and the destination inside staging, `len` bytes each
            unsafe {
                let source = self.ring.ring_at().as_ptr().add(at + HEAD + from);
                atomic_copy_relaxed(source, out.cast(), len);
            }
            let whole = ((HEAD + from + len) / LINE * LINE).min(frame - LINE);
            while summing && summed < whole {
                let line = self.staging[to + summed..].first_chunk::<LINE>().unwrap();
                sum.line(words(line));
                summed += LINE;
            }
        }
        let last = self.staging[to + frame - LINE..]
            .first_chunk::<LINE>()
            .unwrap();
        match summing {
            true => sum.close(words(last)),
            false => u64::from(last[0]),
        }
    }

    /// The exporter as it runs: its stream opens the frame, takes the payload a chunk at a time, sums each chunk once it is copied and closes the frame.
    ///
    /// The copy is the one a follower makes of a payload its journal holds inline. A larger payload it reads with `pread`, and the stream sums it the same way.
    fn staged_by_the_stream(&mut self, at: usize, frame: usize) -> u64 {
        let payload = frame - HEAD - TRAILER;
        let body = HEAD - BODY_AT + payload;
        self.stream.reclaim(self.stream.head());
        self.stream.open(Kind::Event, body, 0);
        for from in (0..payload).step_by(CHUNK) {
            let len = CHUNK.min(payload - from);
            let out = self.stream.body(body)[HEAD - BODY_AT + from..][..len].as_mut_ptr();
            // SAFETY: the source range is inside the ring and the destination inside the body of the frame just opened, `len` bytes each
            unsafe {
                let source = self.ring.ring_at().as_ptr().add(at + HEAD + from);
                atomic_copy_relaxed(source, out.cast(), len);
            }
            match from + len == payload {
                true => self.stream.commit(),
                false => self.stream.publish(HEAD + from + len),
            }
        }
        self.stream.head()
    }

    /// What an exporter that summed as it copied could reach at best: source and staging both on a line, every word loaded once, stored and summed. It needs the copy in its own hands, which it has for an inline payload and not for one read with `pread`.
    fn staged_fused(&mut self, at: usize, frame: usize) -> u64 {
        let to = self.staged(at, frame);
        let out = &mut self.staging[to..][..frame];
        self.ring.copy_summed(at, out, self.seed.sum())
    }
}

type Pass = fn(&mut Bench, usize, usize) -> u64;

fn spread(bench: &mut Bench, pass: Pass, frame: usize, cold: bool) -> [Duration; 3] {
    let visits = RING / frame / (RUNS + 1);
    let mut runs: Vec<Duration> = (0..RUNS)
        .map(|run| {
            let started = Instant::now();
            let mut all = 0;
            for visit in 0..visits {
                let at = usize::from(cold) * (run * visits + visit) * frame;
                all ^= pass(bench, black_box(at), frame);
            }
            black_box(all);
            started.elapsed() / visits as u32
        })
        .collect();
    runs.sort();
    [runs[0], runs[RUNS / 2], runs[RUNS - 1]]
}

#[test]
#[ignore = "a measurement, run in release with HYDRANT_RDMA_MEASURE set"]
fn the_passes_over_a_frame_cost_each_side_this_much() {
    if env::var_os(MEASURE).is_none() {
        return;
    }
    let mut bench = Bench::new();
    let passes: [(&str, Pass); 10] = [
        ("reader: plain copy to the caller", Bench::plain_copy),
        ("reader: copy, sum, copy to the caller", Bench::three_passes),
        ("reader: fused, copy to the caller", Bench::fused_then_copy),
        ("reader: fused, payload lent", Bench::fused_and_lent),
        ("lending reader: sum in place", Bench::summed_in_place),
        ("exporter: copy", Bench::staged_unsummed),
        (
            "exporter: the stream, summing each copy",
            Bench::staged_by_the_stream,
        ),
        (
            "exporter: copy, sum each 4 KiB",
            Bench::staged_then_summed_by_block,
        ),
        ("exporter: fused, both on a line", Bench::staged_fused),
        ("sum of the reader's own copy", |bench, _, frame| {
            bench.seed.sum_of(black_box(&bench.own[..frame]))
        }),
    ];
    println!(
        "ns per frame, least / median / most of {RUNS} runs, over a {} MiB ring",
        RING >> 20
    );
    for frame in FRAMES {
        for (name, pass) in passes {
            let cold = spread(&mut bench, pass, frame, true);
            let hot = spread(&mut bench, pass, frame, false);
            let ns = |runs: [Duration; 3]| {
                runs.map(|run| run.as_nanos())
                    .map(|ns| format!("{ns:>6}"))
                    .join(" / ")
            };
            println!(
                "{:>8} B  {name:<40} cold {}   hot {}",
                frame,
                ns(cold),
                ns(hot)
            );
        }
    }
}
