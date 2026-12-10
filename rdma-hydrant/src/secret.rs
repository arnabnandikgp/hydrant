use std::{fmt, fs, io, path::Path, ptr};

const HEX_RADIX: u32 = 16;
const NIBBLE_BITS: u32 = 4;
const HEX_PAIR: usize = 2;

#[derive(Clone)]
pub struct Secret([u8; Secret::BYTES]);

impl Secret {
    pub const BYTES: usize = 32;

    pub fn from_bytes(bytes: [u8; Self::BYTES]) -> Self {
        Self(bytes)
    }

    pub fn from_file(path: impl AsRef<Path>) -> io::Result<Self> {
        let contents = fs::read(path)?;
        Self::raw(&contents)
            .or_else(|| Self::hex(contents.trim_ascii()))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a secret file holds 64 hex characters or 32 raw bytes",
                )
            })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.0
    }

    fn raw(contents: &[u8]) -> Option<Self> {
        contents.try_into().ok().map(Self)
    }

    fn hex(text: &[u8]) -> Option<Self> {
        let (pairs, odd) = text.as_chunks::<HEX_PAIR>();
        if !odd.is_empty() || pairs.len() != Self::BYTES {
            return None;
        }
        let mut bytes = [0; Self::BYTES];
        for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
            *byte = (digit(*high)? << NIBBLE_BITS) | digit(*low)?;
        }
        Some(Self(bytes))
    }
}

fn digit(character: u8) -> Option<u8> {
    char::from(character)
        .to_digit(HEX_RADIX)
        .and_then(|digit| u8::try_from(digit).ok())
}

impl Drop for Secret {
    fn drop(&mut self) {
        for byte in &mut self.0 {
            // SAFETY: the byte is a live, exclusively borrowed element; the volatile write keeps the wipe from being optimised away
            unsafe { ptr::write_volatile(byte, 0) };
        }
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str("Secret(..)")
    }
}

#[cfg(test)]
mod tests {
    use {super::*, std::process};

    const BYTE: u8 = 0xab;
    const HEX: &str = "abababababababababababababababababababababababababababababababab\n";

    fn written(name: &str, contents: &[u8]) -> io::Result<Secret> {
        let path =
            std::env::temp_dir().join(format!("rdma-hydrant-secret-{name}-{}", process::id()));
        fs::write(&path, contents).unwrap();
        let secret = Secret::from_file(&path);
        fs::remove_file(&path).unwrap();
        secret
    }

    #[test]
    fn a_file_of_hex_characters_or_raw_bytes_is_a_secret() {
        let hex = written("hex", HEX.as_bytes()).unwrap();
        let raw = written("raw", &[BYTE; Secret::BYTES]).unwrap();

        assert_eq!(hex.0, [BYTE; Secret::BYTES]);
        assert_eq!(raw.0, hex.0);
    }

    #[test]
    fn a_file_of_any_other_length_or_a_stray_character_is_refused() {
        let short = written("short", &HEX.as_bytes()[1..]);
        let stray = written("stray", HEX.replace('a', "g").as_bytes());

        assert_eq!(short.unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(stray.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn debug_never_shows_the_bytes() {
        let shown = format!("{:?}", Secret::from_bytes([BYTE; Secret::BYTES]));

        assert!(!shown.contains("ab") && !shown.contains(&BYTE.to_string()));
    }
}
