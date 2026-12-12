//! Serves a capture as the daemon does, with the daemon's flags, and prints how many allocations and bytes the run made.
#[path = "support/mod.rs"]
mod support;

use {
    clap::Parser,
    solana_hydrant::bench::Args,
    std::{
        alloc::{GlobalAlloc, Layout, System},
        ffi::OsString,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering::Relaxed},
    },
};

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);
static ALLOCATED_BYTES: AtomicU64 = AtomicU64::new(0);

struct Counting;

// SAFETY: every method forwards its arguments unchanged to the system allocator
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        ALLOCATED_BYTES.fetch_add(layout.size() as u64, Relaxed);
        // SAFETY: the caller's GlobalAlloc obligations pass through unchanged
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller's GlobalAlloc obligations pass through unchanged
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        ALLOCATED_BYTES.fetch_add(new_size as u64, Relaxed);
        // SAFETY: the caller's GlobalAlloc obligations pass through unchanged
        unsafe { System.realloc(pointer, layout, new_size) }
    }
}

#[derive(Parser)]
struct Cli {
    capture: PathBuf,
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    flags: Vec<OsString>,
}

impl Cli {
    fn daemon_args(self) -> Vec<OsString> {
        let program = OsString::from("counted_serve");
        let capture = [OsString::from("--capture"), self.capture.into()];
        [program]
            .into_iter()
            .chain(capture)
            .chain(self.flags)
            .collect()
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

fn main() {
    let serving = support::parse::<Cli>().daemon_args();
    Args::from_argv(serving)
        .unwrap_or_else(|refusal| refusal.exit())
        .run()
        .unwrap();
    println!(
        "allocations {} bytes {}",
        ALLOCATIONS.load(Relaxed),
        ALLOCATED_BYTES.load(Relaxed)
    );
}
