use {
    super::handshake::Refusal,
    crate::{
        Secret,
        mac::{self, DIGEST, Digest},
    },
    std::{
        fs::File,
        io::{self, Read},
    },
};

pub(super) const NONCE: usize = 32;
pub(super) const TAG: usize = DIGEST;
const URANDOM: &str = "/dev/urandom";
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
            (None, _) => Ok(None),
            (Some(_), None) => Err(Refusal::Unauthenticated),
            (Some(secret), Some(reader)) => Ok(Some(Self::new(secret, &reader, &fresh()?, hello))),
        }
    }

    pub(super) fn reading(
        secret: Option<&Secret>,
        reader: Option<Nonce>,
        exporter: &Nonce,
        hello: &[u8],
    ) -> Option<Self> {
        secret
            .zip(reader)
            .map(|(secret, reader)| Self::new(secret, &reader, exporter, hello))
    }

    pub(super) fn exporter_nonce(&self) -> &Nonce {
        &self.exporter
    }

    pub(super) fn pad(&self) -> u64 {
        self.pad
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

fn fresh() -> io::Result<Nonce> {
    let mut nonce = [0; NONCE];
    File::open(URANDOM)?.read_exact(&mut nonce)?;
    Ok(nonce)
}
