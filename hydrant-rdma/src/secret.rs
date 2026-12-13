use std::{fmt, fs, io, path::Path, ptr};

const HEX_RADIX: u32 = 16;
const NIBBLE_BITS: u32 = 4;
const HEX_PAIR: usize = 2;

/// A 32-byte secret shared by an exporter and its readers, set with [`Binding::secret`](crate::Binding::secret) and [`Dialing::secret`](crate::Dialing::secret).
///
/// When both ends hold the same secret, each proves it in the handshake with an HMAC-SHA-256 over a fresh nonce from each end and every handshake field, and refuses a peer that cannot: see [`ConnectError::Unauthenticated`](crate::ConnectError::Unauthenticated). The exporter checks a reader's proof before it attaches to the journal or creates a queue pair for it. A machine in the middle cannot change a handshake field without failing the proof, and a recorded handshake cannot be replayed. The secret never crosses the network, and the key that seals the frames crosses it masked with a value derived from the secret and the nonces.
///
/// The secret decides who is admitted and binds the handshake. It does not encrypt the events, which RoCE carries in clear, and it does not authenticate the frames on the data path.
///
/// `Debug` never shows the bytes, and they are overwritten with zeros when the value is dropped. The builders keep clones, which are wiped the same way.
#[derive(Clone)]
pub struct Secret([u8; Secret::BYTES]);

impl Secret {
    /// The length of a secret in bytes.
    pub const BYTES: usize = 32;

    /// The secret with these bytes. The array is copied in, and the caller's copy is not wiped.
    pub fn from_bytes(bytes: [u8; Self::BYTES]) -> Self {
        Self(bytes)
    }

    /// Reads a secret from a file that holds exactly 32 raw bytes, or 64 hex characters of either case with ASCII whitespace around them ignored. The buffer the file is read into is not wiped.
    ///
    /// # Errors
    ///
    /// The error of reading the file, or one of kind `InvalidData` when it holds neither.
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
            std::env::temp_dir().join(format!("hydrant-rdma-secret-{name}-{}", process::id()));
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
