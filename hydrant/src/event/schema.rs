const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

pub(super) const fn of(stream: &str) -> u64 {
    let bytes = stream.as_bytes();
    let mut hash = FNV_OFFSET_BASIS;
    let mut at = 0;
    while at < bytes.len() {
        hash = (hash ^ bytes[at] as u64).wrapping_mul(FNV_PRIME);
        at += 1;
    }
    hash
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{Event, ring::toy::Note},
    };

    #[test]
    fn the_schema_of_a_stream_is_its_fnv_1a_hash() {
        assert_eq!(of(""), FNV_OFFSET_BASIS);
        assert_eq!(of("a"), 0xaf63_dc4c_8601_ec8c);
    }

    #[test]
    fn an_event_takes_a_stable_schema_from_its_stream_that_another_stream_does_not_share() {
        assert_eq!(Note::SCHEMA, 0xaf3d_b52e_a329_bc08);
        assert_ne!(Note::SCHEMA, of("toy.notes.v2"));
    }
}
