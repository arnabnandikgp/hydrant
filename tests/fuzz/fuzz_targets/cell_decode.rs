#![no_main]

use {
    hydrant::ring::{Cell, Publishable, toy::Toy},
    libfuzzer_sys::fuzz_target,
};

fuzz_target!(|bytes: &[u8]| {
    let Ok(cell) = Cell::<Toy>::decode(bytes) else {
        return;
    };
    assert!(cell.index() < cell.count());
    assert!(cell.data().len() <= Toy::CHUNK_CAPACITY);
    let (start, end) = (
        bytes.as_ptr() as usize,
        bytes.as_ptr() as usize + bytes.len(),
    );
    let data = cell.data().as_ptr() as usize;
    assert!(start <= data && data + cell.data().len() <= end);
});
