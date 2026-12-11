use {
    clap::Parser,
    hydrant::journal::{JournalConfig, Opened, Read, SweepStats, open},
    std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
        sync::{
            Arc,
            atomic::{
                AtomicBool, AtomicUsize,
                Ordering::{Relaxed, SeqCst},
            },
        },
        thread,
        time::Instant,
    },
};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static LARGE_FREES: AtomicUsize = AtomicUsize::new(0);
static LARGE_FREES_ON_READERS: AtomicUsize = AtomicUsize::new(0);
const LARGE_FLOOR: usize = 32 * 1024;

thread_local! {
    static IS_READER: Cell<bool> = const { Cell::new(false) };
}

// SAFETY: every method forwards to `System` unchanged and only adds bookkeeping
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grow(layout.size());
        // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grow(layout.size());
        // SAFETY: the caller upholds the `GlobalAlloc::alloc_zeroed` contract
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        if layout.size() >= LARGE_FLOOR {
            LARGE_FREES.fetch_add(1, Relaxed);
            if IS_READER.try_with(Cell::get).unwrap_or(false) {
                LARGE_FREES_ON_READERS.fetch_add(1, Relaxed);
            }
        }
        // SAFETY: the caller upholds the `GlobalAlloc::dealloc` contract
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

#[derive(Clone, Copy)]
struct Blob;

#[derive(Parser)]
struct Args {
    /// Journal budget in MiB
    budget_mib: usize,
    /// Size of each record in bytes
    record_bytes: usize,
    /// Number of readers
    readers: usize,
}

fn main() {
    let Args {
        budget_mib,
        record_bytes,
        readers,
    } = Args::parse();
    let budget = budget_mib << 20;
    let total = budget / record_bytes * 20;
    let base = LIVE.load(Relaxed);
    let Opened {
        mut writer,
        ports,
        observer,
        ..
    } = open::<Blob>(
        JournalConfig::default()
            .with_budget(budget)
            .with_ports(readers),
    )
    .unwrap();
    let opened = LIVE.load(Relaxed) - base;
    PEAK.store(base, Relaxed);
    let stop = Arc::new(AtomicBool::new(false));
    let threads: Vec<_> = ports
        .into_iter()
        .map(|mut port| {
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                IS_READER.with(|reader| reader.set(true));
                let (mut cursor, mut worst, mut read) = (port.start(), 0u128, 0u64);
                while !stop.load(Relaxed) {
                    let started = Instant::now();
                    let outcome = port.read(&mut cursor);
                    worst = worst.max(started.elapsed().as_nanos());
                    match outcome {
                        Read::Record(_) => read += 1,
                        Read::Ended(_) => break,
                        Read::Lapped { .. } | Read::Idle => std::hint::spin_loop(),
                    }
                }
                (worst, read)
            })
        })
        .collect();
    let payload = vec![1u8; record_bytes];
    let mut worst_append = 0u128;
    let mut peak_retained = 0;
    for position in 0..total as u64 {
        let started = Instant::now();
        writer.put(&payload, Blob, position);
        writer.end_sweep(SweepStats::default());
        worst_append = worst_append.max(started.elapsed().as_nanos());
        peak_retained = peak_retained.max(observer.retained_bytes());
    }
    let peak = PEAK.load(Relaxed) - base;
    stop.store(true, SeqCst);
    let outcomes: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    println!(
        "budget {budget_mib} MiB record {record_bytes} B readers {readers}: mapped segments {:.1} MiB, peak heap including them {:.1} MiB = {:.2}x budget | observer retained peak {:.1} MiB = {:.2}x | worst append {} us",
        opened as f64 / (1u64 << 20) as f64,
        peak as f64 / (1u64 << 20) as f64,
        peak as f64 / budget as f64,
        peak_retained as f64 / (1u64 << 20) as f64,
        peak_retained as f64 / budget as f64,
        worst_append / 1000,
    );
    println!(
        "  worst Port::read per reader (us, records): {:?}",
        outcomes
            .iter()
            .map(|(worst, read)| (worst / 1000, *read))
            .collect::<Vec<_>>()
    );
    println!(
        "  frees of buffers of {} KiB or more: {} of which on reader threads: {}",
        LARGE_FLOOR >> 10,
        LARGE_FREES.load(Relaxed),
        LARGE_FREES_ON_READERS.load(Relaxed)
    );
}

fn grow(bytes: usize) {
    let now = LIVE.fetch_add(bytes, Relaxed) + bytes;
    PEAK.fetch_max(now, Relaxed);
}
