use {
    crate::account_event::{ACCOUNT_RING, AccountHeader, AccountUpdate},
    agave_event_system::wincode::ReadResult,
    hydrant::ring::{Cell, Publishable},
    prost::Message,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        io::{self, Read},
        ops::Range,
    },
    yellowstone_grpc_proto::geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
};

const CAPTURE_MAGIC: [u8; 8] = *b"AUSCAP5\0";
const FILE_HEADER_SIZE: usize = 16;
const CELL_CAPACITY: Range<usize> = 8..12;
const MAX_RECORD: usize = AccountUpdate::CELL_SIZE;
const RECORD_HEADER_SIZE: usize = 16;
const RECEIVED_AT_NS: Range<usize> = 0..8;
const LANE: Range<usize> = 8..12;
const LEN: Range<usize> = 12..16;

/// One ring cell as a capture file recorded it. Public only for the workspace's benches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureRecord {
    /// The monotonic clock when the capturing reader took the cell, in nanoseconds: the clock of the cell's publish stamp.
    pub received_at_ns: u64,
    /// The ring lane the cell was read from, below the publishing threads of `ACCOUNT_RING`.
    pub lane: u32,
    /// The cell's encoding without its padding, at most a cell long.
    pub encoded: Vec<u8>,
}

impl CaptureRecord {
    /// Decodes the cell, or fails when the bytes are not a well-formed cell of the account ring.
    pub fn decode(&self) -> ReadResult<Cell<'_, AccountUpdate>> {
        Cell::decode(&self.encoded)
    }
}

// File header: magic, u32 cell capacity, u32 reserved. Record: u64 received_at_ns, u32 lane,
// u32 len, then the chunk's wincode encoding (the cell minus its padding). Little-endian.
/// Iterates over the records of a capture file. Public only for the workspace's benches.
///
/// A record that names a lane the ring does not have or is longer than a cell yields an `InvalidData` error, and one cut short an `UnexpectedEof` error, before any allocation of the claimed length.
pub struct CaptureReader<R> {
    reader: R,
    cell_capacity: u32,
}

impl<R: Read> CaptureReader<R> {
    /// Reads the file header. Fails with `InvalidData` when it is not that of an account-update capture, or with the error of the read.
    pub fn new(mut reader: R) -> io::Result<Self> {
        let mut header = [0; FILE_HEADER_SIZE];
        reader.read_exact(&mut header)?;
        if header[..CAPTURE_MAGIC.len()] != CAPTURE_MAGIC {
            return Err(invalid_data("not an account update capture"));
        }
        Ok(Self {
            reader,
            cell_capacity: u32::from_le_bytes(header[CELL_CAPACITY].try_into().unwrap()),
        })
    }

    fn read_record(&mut self) -> io::Result<Option<CaptureRecord>> {
        let mut header = [0; RECORD_HEADER_SIZE];
        if !read_exact_or_eof(&mut self.reader, &mut header)? {
            return Ok(None);
        }
        let lane = u32::from_le_bytes(header[LANE].try_into().unwrap());
        if lane as usize >= ACCOUNT_RING.publishing_threads {
            return Err(invalid_data("record names a lane the ring does not have"));
        }
        let len = u32::from_le_bytes(header[LEN].try_into().unwrap());
        if len > self.cell_capacity.min(MAX_RECORD as u32) {
            return Err(invalid_data("record is larger than a cell"));
        }
        let mut encoded = vec![0; len as usize];
        self.reader.read_exact(&mut encoded)?;
        Ok(Some(CaptureRecord {
            received_at_ns: u64::from_le_bytes(header[RECEIVED_AT_NS].try_into().unwrap()),
            lane,
            encoded,
        }))
    }
}

impl<R: Read> Iterator for CaptureReader<R> {
    type Item = io::Result<CaptureRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        self.read_record().transpose()
    }
}

fn read_exact_or_eof(reader: &mut impl Read, buffer: &mut [u8]) -> io::Result<bool> {
    let mut filled = 0;
    while filled < buffer.len() {
        match reader.read(&mut buffer[filled..]) {
            Ok(0) if filled == 0 => return Ok(false),
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(read) => filled += read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(true)
}

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

impl AccountHeader {
    /// Rebuilds a header from the payload the daemon journaled for an update, with `position` as its slot and `published_at_ns` as its stamp.
    ///
    /// `None` when `wire` is not one encoded `SubscribeUpdate` holding an account, or its pubkey, owner or signature has the wrong length. Public only for the workspace's own use.
    pub fn from_wire(wire: &[u8], position: u64, published_at_ns: u64) -> Option<Self> {
        let decoded = SubscribeUpdate::decode(wire).ok()?;
        let Some(UpdateOneof::Account(account)) = decoded.update_oneof else {
            return None;
        };
        let info = account.account?;
        Some(Self {
            published_at_ns,
            slot: position,
            bank_id: account.bank_id.unwrap_or_default(),
            write_version: info.write_version,
            pubkey: Pubkey::try_from(info.pubkey.as_slice()).ok()?,
            owner: Pubkey::try_from(info.owner.as_slice()).ok()?,
            lamports: info.lamports,
            executable: info.executable,
            rent_epoch: info.rent_epoch,
            txn_signature: match info.txn_signature {
                Some(bytes) => Some(Signature::try_from(bytes.as_slice()).ok()?),
                None => None,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn capture(cell_capacity: u32, len: u32) -> Vec<u8> {
        let mut bytes = CAPTURE_MAGIC.to_vec();
        bytes.extend(cell_capacity.to_le_bytes());
        bytes.extend([0; 4]);
        bytes.extend([0; 12]);
        bytes.extend(len.to_le_bytes());
        bytes
    }

    #[test]
    fn a_record_longer_than_any_cell_is_an_error_not_an_allocation() {
        let bytes = capture(u32::MAX, u32::MAX);

        let outcome = CaptureReader::new(bytes.as_slice()).unwrap().next();

        assert_eq!(
            outcome.unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn a_record_for_a_lane_the_ring_does_not_have_is_an_error_not_a_billion_lanes() {
        let mut bytes = capture(MAX_RECORD as u32, 0);
        bytes[24..28].copy_from_slice(&u32::MAX.to_le_bytes());

        let outcome = CaptureReader::new(bytes.as_slice()).unwrap().next();

        assert_eq!(
            outcome.unwrap().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn a_record_that_fits_a_cell_but_is_cut_short_is_an_eof_error() {
        let bytes = capture(MAX_RECORD as u32, MAX_RECORD as u32);

        let outcome = CaptureReader::new(bytes.as_slice()).unwrap().next();

        assert_eq!(
            outcome.unwrap().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }
}
