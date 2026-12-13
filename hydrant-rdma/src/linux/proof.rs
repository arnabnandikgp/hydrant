use {
    super::handshake::Refusal,
    crate::{
        Secret,
        mac::{self, DIGEST, Digest},
    },
    std::io,
};

pub(super) const NONCE: usize = 32;
pub(super) const TAG: usize = DIGEST;
const NO_FLAGS: libc::c_uint = 0;
const SEAL_KEY: &[u8] = b"hydrant rdma seal key";
const EXPORTER_SAYS: &[u8] = b"hydrant rdma exporter";
const READER_SAYS: &[u8] = b"hydrant rdma reader";
const PAD: usize = size_of::<u64>();

pub(super) type Nonce = [u8; NONCE];

#[derive(Clone, Copy)]
pub(super) enum Role {
    Exporter,
    Reader,
}

impl Role {
    fn says(self) -> &'static [u8] {
        match self {
            Self::Exporter => EXPORTER_SAYS,
            Self::Reader => READER_SAYS,
        }
    }
}

pub(super) struct Pact {
    secret: Secret,
    exporter: Nonce,
    pad: u64,
    heard: Vec<u8>,
}

impl Pact {
    pub(super) fn new(secret: &Secret, reader: &Nonce, exporter: &Nonce, hello: &[u8]) -> Self {
        let derived = mac::hmac(secret.bytes(), &[SEAL_KEY, reader, exporter]);
        let mut pad = [0; PAD];
        pad.copy_from_slice(&derived[..PAD]);
        Self {
            secret: secret.clone(),
            exporter: *exporter,
            pad: u64::from_le_bytes(pad),
            heard: hello.to_vec(),
        }
    }

    pub(super) fn answering(
        secret: Option<&Secret>,
        reader: Option<Nonce>,
        hello: &[u8],
    ) -> Result<Option<Self>, Refusal> {
        match (secret, reader) {
            (None, None) => Ok(None),
            (None, Some(_)) | (Some(_), None) => Err(Refusal::Unauthenticated),
            (Some(secret), Some(reader)) => Ok(Some(Self::new(secret, &reader, &fresh()?, hello))),
        }
    }

    pub(super) fn exporter_nonce(&self) -> &Nonce {
        &self.exporter
    }

    pub(super) fn pad(&self) -> u64 {
        self.pad
    }

    pub(super) fn hear(&mut self, frame: &[u8]) {
        self.heard.extend_from_slice(frame);
    }

    pub(super) fn sign(&mut self, role: Role, mut frame: Vec<u8>) -> Vec<u8> {
        let tag = self.tag(role, &frame);
        frame.extend_from_slice(&tag);
        self.heard.extend_from_slice(&frame);
        frame
    }

    pub(super) fn check<'f>(&mut self, role: Role, frame: &'f [u8]) -> Option<&'f [u8]> {
        let (body, tag) = frame.split_last_chunk::<TAG>()?;
        let proven = mac::same(&self.tag(role, body), tag);
        self.heard.extend_from_slice(frame);
        proven.then_some(body)
    }

    fn tag(&self, role: Role, body: &[u8]) -> Digest {
        mac::hmac(self.secret.bytes(), &[role.says(), &self.heard, body])
    }
}

pub(super) fn claim(secret: Option<&Secret>) -> io::Result<Option<Nonce>> {
    secret.map(|_| fresh()).transpose()
}

pub(super) fn fresh() -> io::Result<Nonce> {
    let mut nonce = [0; NONCE];
    loop {
        // SAFETY: the nonce has room for the `NONCE` bytes asked for
        let filled = unsafe { libc::getrandom(nonce.as_mut_ptr().cast(), NONCE, NO_FLAGS) };
        match usize::try_from(filled) {
            Ok(NONCE) => return Ok(nonce),
            Ok(_) => {}
            Err(_) => {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_nonces_are_filled_and_differ() {
        let (one, other) = (fresh().unwrap(), fresh().unwrap());

        assert_ne!(one, [0; NONCE]);
        assert_ne!(one, other);
    }
}
