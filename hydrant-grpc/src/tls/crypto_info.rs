use {
    rustls::{ConnectionTrafficSecrets, ProtocolVersion},
    std::{fmt::Display, hint::black_box, io},
};

const TLS_1_3: u16 = 0x0304;
const TLS_CIPHER_AES_GCM_128: u16 = 51;
const TLS_CIPHER_AES_GCM_256: u16 = 52;
const TLS_CIPHER_CHACHA20_POLY1305: u16 = 54;
const AES_128_KEY_LEN: usize = 16;
const WIDE_KEY_LEN: usize = 32;
const SALT_LEN: usize = 4;
const IV_LEN: usize = 12;
const LARGEST: usize = 56;
const SEQUENCE_LEN: usize = 8;

/// A cipher the kernel can encrypt TLS 1.3 records with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cipher {
    /// AES-128-GCM.
    Aes128Gcm,
    /// AES-256-GCM.
    Aes256Gcm,
    /// ChaCha20-Poly1305.
    Chacha20Poly1305,
}

impl Cipher {
    /// Every cipher.
    pub const ALL: [Self; 3] = [Self::Aes128Gcm, Self::Aes256Gcm, Self::Chacha20Poly1305];

    fn kernel_id(self) -> u16 {
        match self {
            Self::Aes128Gcm => TLS_CIPHER_AES_GCM_128,
            Self::Aes256Gcm => TLS_CIPHER_AES_GCM_256,
            Self::Chacha20Poly1305 => TLS_CIPHER_CHACHA20_POLY1305,
        }
    }

    fn key_len(self) -> usize {
        match self {
            Self::Aes128Gcm => AES_128_KEY_LEN,
            Self::Aes256Gcm | Self::Chacha20Poly1305 => WIDE_KEY_LEN,
        }
    }

    fn salt_len(self) -> usize {
        match self {
            Self::Aes128Gcm | Self::Aes256Gcm => SALT_LEN,
            Self::Chacha20Poly1305 => 0,
        }
    }
}

pub struct CryptoInfo {
    bytes: [u8; LARGEST],
    len: usize,
    cipher: Cipher,
}

impl Drop for CryptoInfo {
    fn drop(&mut self) {
        self.bytes.fill(0);
        black_box(&self.bytes);
    }
}

impl CryptoInfo {
    pub fn of(
        version: ProtocolVersion,
        secrets: &(u64, ConnectionTrafficSecrets),
    ) -> io::Result<Self> {
        if version != ProtocolVersion::TLSv1_3 {
            return Err(unsupported(format!("{version:?}")));
        }
        let (sequence, secrets) = secrets;
        let (cipher, key, iv) = match secrets {
            ConnectionTrafficSecrets::Aes128Gcm { key, iv } => (Cipher::Aes128Gcm, key, iv),
            ConnectionTrafficSecrets::Aes256Gcm { key, iv } => (Cipher::Aes256Gcm, key, iv),
            ConnectionTrafficSecrets::Chacha20Poly1305 { key, iv } => {
                (Cipher::Chacha20Poly1305, key, iv)
            }
            _ => return Err(unsupported("the negotiated cipher")),
        };
        Ok(Self::new(cipher, key.as_ref(), iv.as_ref(), *sequence))
    }

    pub fn probe(cipher: Cipher) -> Self {
        Self::new(cipher, &[0; LARGEST][..cipher.key_len()], &[0; IV_LEN], 0)
    }

    fn new(cipher: Cipher, key: &[u8], iv: &[u8], sequence: u64) -> Self {
        let (salt, explicit) = iv.split_at(cipher.salt_len());
        let mut info = Self {
            bytes: [0; LARGEST],
            len: 0,
            cipher,
        };
        for part in [
            &TLS_1_3.to_ne_bytes()[..],
            &cipher.kernel_id().to_ne_bytes(),
            explicit,
            key,
            salt,
            &sequence.to_be_bytes(),
        ] {
            info.bytes[info.len..info.len + part.len()].copy_from_slice(part);
            info.len += part.len();
        }
        info
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes[..self.len]
    }

    #[cfg(target_os = "linux")]
    pub fn as_mut_bytes(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.len]
    }

    pub fn cipher(&self) -> Cipher {
        self.cipher
    }

    pub fn sequence(&self) -> u64 {
        let sequence = &self.as_bytes()[self.len - SEQUENCE_LEN..];
        u64::from_be_bytes(sequence.try_into().unwrap_or_default())
    }
}

fn unsupported(what: impl Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("kernel TLS has no mapping for {what}"),
    )
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        rustls::crypto::cipher::{AeadKey, Iv},
    };

    const KEY: [u8; 32] = [
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25,
        26, 27, 28, 29, 30, 31, 32,
    ];
    const IV: [u8; IV_LEN] = [
        0xa0, 0xa1, 0xa2, 0xa3, 0xa4, 0xa5, 0xa6, 0xa7, 0xa8, 0xa9, 0xaa, 0xab,
    ];
    const SEQUENCE: u64 = 0x0102_0304_0506_0708;
    const SEQUENCE_ON_THE_WIRE: [u8; 8] = [1, 2, 3, 4, 5, 6, 7, 8];
    const KERNEL_STRUCT_SIZES: [usize; 3] = [40, 56, 56];

    fn concatenated(parts: &[&[u8]]) -> Vec<u8> {
        parts.concat()
    }

    #[test]
    fn aes_256_gcm_lays_out_explicit_iv_key_salt_and_big_endian_sequence() {
        let secrets = (
            SEQUENCE,
            ConnectionTrafficSecrets::Aes256Gcm {
                key: AeadKey::from(KEY),
                iv: Iv::from(IV),
            },
        );

        let info = CryptoInfo::of(ProtocolVersion::TLSv1_3, &secrets).unwrap();

        assert_eq!(
            (info.cipher(), info.sequence()),
            (Cipher::Aes256Gcm, SEQUENCE)
        );
        assert_eq!(
            info.as_bytes(),
            concatenated(&[
                &0x0304u16.to_ne_bytes(),
                &52u16.to_ne_bytes(),
                &IV[SALT_LEN..],
                &KEY,
                &IV[..SALT_LEN],
                &SEQUENCE_ON_THE_WIRE,
            ])
        );
    }

    #[test]
    fn chacha20_poly1305_carries_the_whole_iv_and_no_salt() {
        let secrets = (
            SEQUENCE,
            ConnectionTrafficSecrets::Chacha20Poly1305 {
                key: AeadKey::from(KEY),
                iv: Iv::from(IV),
            },
        );

        let info = CryptoInfo::of(ProtocolVersion::TLSv1_3, &secrets).unwrap();

        assert_eq!(
            info.as_bytes(),
            concatenated(&[
                &0x0304u16.to_ne_bytes(),
                &54u16.to_ne_bytes(),
                &IV,
                &KEY,
                &SEQUENCE_ON_THE_WIRE,
            ])
        );
    }

    #[test]
    fn each_cipher_fills_its_kernel_struct_exactly() {
        let sizes = Cipher::ALL.map(|cipher| CryptoInfo::probe(cipher).as_bytes().len());

        assert_eq!(sizes, KERNEL_STRUCT_SIZES);
        assert_eq!(
            &CryptoInfo::probe(Cipher::Aes128Gcm).as_bytes()[..4],
            concatenated(&[&0x0304u16.to_ne_bytes(), &51u16.to_ne_bytes()])
        );
    }

    #[test]
    fn versions_before_tls_1_3_are_not_handed_to_the_kernel() {
        let secrets = (
            0,
            ConnectionTrafficSecrets::Aes256Gcm {
                key: AeadKey::from(KEY),
                iv: Iv::from(IV),
            },
        );

        let refused = CryptoInfo::of(ProtocolVersion::TLSv1_2, &secrets)
            .err()
            .unwrap();

        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
    }
}
