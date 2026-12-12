#![no_main]

use {
    hydrant::ring::fuzzing::{attach, inherits_attachment},
    libfuzzer_sys::fuzz_target,
    std::{env, path::PathBuf, process, sync::LazyLock},
};

const WORD: usize = 8;
const RECORD_LEN: usize = 2 * WORD;
const ATTACHED: u64 = 0;
const OWNED_FORMAT: u64 = 2;

static DIRECTORY: LazyLock<PathBuf> =
    LazyLock::new(|| env::temp_dir().join(format!("hydrant-fuzz-lock-{}", process::id())));

fn expected(file: &[u8], queue: u64) -> bool {
    let Some((record, padding)) = file.split_at_checked(RECORD_LEN) else {
        return false;
    };
    let recorded = u64::from_le_bytes(record[..WORD].try_into().unwrap());
    let stage = u64::from_le_bytes(record[WORD..].try_into().unwrap());
    let padding = match padding.split_at_checked(WORD) {
        Some((owner, rest)) if owner.iter().any(|byte| *byte != 0) => {
            let owner = u64::from_le_bytes(owner.try_into().unwrap());
            if owner >> 32 != OWNED_FORMAT || owner as u32 == 0 {
                return false;
            }
            rest
        }
        _ => padding,
    };
    padding.iter().all(|byte| *byte == 0) && recorded == queue && stage == ATTACHED
}

fuzz_target!(|input: (u64, &[u8])| {
    let (queue, file) = input;
    let inherited = inherits_attachment(&DIRECTORY, file, queue);
    assert_eq!(inherited.unwrap_or(false), expected(file, queue));
    if inherited.is_some() {
        assert_eq!(attach(&DIRECTORY, queue), Some(true));
    }
});
