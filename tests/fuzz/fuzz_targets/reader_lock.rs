#![no_main]

use {
    hydrant::ring::{
        fuzzing::{attach, inherits_attachment},
        toy::{TempPath, remove},
    },
    libfuzzer_sys::fuzz_target,
    std::{panic, path::PathBuf, sync::Once},
};

const WORD: usize = 8;
const RECORD_LEN: usize = 2 * WORD;
const ATTACHED: u64 = 1;

static REMOVED_ON_PANIC: Once = Once::new();

fn expected(file: &[u8], queue: u64) -> bool {
    let Some((record, padding)) = file.split_at_checked(RECORD_LEN) else {
        return false;
    };
    let recorded = u64::from_le_bytes(record[..WORD].try_into().unwrap());
    let stage = u64::from_le_bytes(record[WORD..].try_into().unwrap());
    padding.iter().all(|byte| *byte == 0) && recorded == queue && stage == ATTACHED
}

/// libFuzzer's panic hook aborts the process before unwinding could drop the directory, so the hook installed here removes it first and then hands the panic on.
fn remove_on_panic(directory: PathBuf) {
    let aborting = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        remove(&directory);
        aborting(info);
    }));
}

fuzz_target!(|input: (u64, &[u8])| {
    let (queue, file) = input;
    let directory = TempPath::new("fuzz-lock");
    REMOVED_ON_PANIC.call_once(|| remove_on_panic(directory.to_path_buf()));
    let inherited = inherits_attachment(&directory, file, queue);
    assert_eq!(inherited.unwrap_or(false), expected(file, queue));
    if inherited.is_some() {
        assert_eq!(attach(&directory, queue), Some(true));
    }
});
