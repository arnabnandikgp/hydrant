#![no_main]

use {
    hydrant::ring::Publishable,
    hydrant_fuzz::{
        account_event::{ACCOUNT_RING, AccountUpdate},
        capture::CaptureReader,
    },
    libfuzzer_sys::fuzz_target,
};

fuzz_target!(|bytes: &[u8]| {
    let Ok(reader) = CaptureReader::new(bytes) else {
        return;
    };
    let mut consumed = 0;
    for record in reader.map_while(Result::ok) {
        assert!(record.encoded.len() <= AccountUpdate::CELL_SIZE);
        assert!((record.lane as usize) < ACCOUNT_RING.publishing_threads);
        consumed += record.encoded.len();
        let _ = record.decode();
    }
    assert!(consumed <= bytes.len());
});
