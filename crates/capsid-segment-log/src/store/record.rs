// How a chunk file holds an entry: the length of what is stored, a checksum
// of the rest, the entry's index and generation, the last index that was
// synced before this record was written, and the entry, sealed.

use capsid_core::{
    len_u64,
    units::{MIB, bytes_usize},
};
use capsid_error::Result;
use capsid_host::secret::ENTRY_OVERHEAD;

// What stands before each record's bytes.
pub(crate) const RECORD_HEADER_BYTES: usize = 4 + 4 + 8 + 8 + 8;

// The most one entry may hold; larger lengths are damage.
pub(crate) const MAX_ENTRY_BYTES: u64 = 16 * MIB;

// The most a record may hold: an entry's bytes, sealed.
const MAX_RECORD_DATA_BYTES: usize = bytes_usize(MAX_ENTRY_BYTES) + ENTRY_OVERHEAD;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) index: u64,

    pub(crate) generation: u64,

    // Every entry through this index was synced before this one was written.
    pub(crate) synced: u64,

    // The bytes after the header.
    pub(crate) length: u32,
}

fn checksum(header: &[u8], data: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(header);
    hasher.update(data);
    hasher.finalize()
}

pub(crate) fn encode(index: u64, generation: u64, synced: u64, data: &[u8]) -> Result<Vec<u8>> {
    let mut covered = [0; 24];
    covered[..8].copy_from_slice(&index.to_be_bytes());
    covered[8..16].copy_from_slice(&generation.to_be_bytes());
    covered[16..].copy_from_slice(&synced.to_be_bytes());

    let mut record = Vec::with_capacity(RECORD_HEADER_BYTES + data.len());
    record.extend_from_slice(&u32::try_from(data.len())?.to_be_bytes());
    record.extend_from_slice(&checksum(&covered, data).to_be_bytes());
    record.extend_from_slice(&covered);
    record.extend_from_slice(data);
    Ok(record)
}

// The record at the start of `bytes`, when it is whole and checks.
pub(crate) fn parse(bytes: &[u8]) -> Option<Record> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    let (sum, rest) = rest.split_first_chunk::<4>()?;
    let covered = rest.get(..24)?;
    let (index, fields) = covered.split_first_chunk::<8>()?;
    let (generation, synced) = fields.split_first_chunk::<8>()?;
    let length = u32::from_be_bytes(*length);
    let size = usize::try_from(length).ok()?;
    if size > MAX_RECORD_DATA_BYTES {
        return None;
    }

    let data = rest.get(24..24 + size)?;
    (checksum(covered, data) == u32::from_be_bytes(*sum)).then_some(Record {
        index: u64::from_be_bytes(*index),
        generation: u64::from_be_bytes(*generation),
        synced: u64::from_be_bytes(synced.try_into().ok()?),
        length,
    })
}

// The greatest synced index that a whole record in `bytes` names, wherever it
// starts, for the bytes after a record that doesn't check.
pub(crate) fn synced_within(bytes: &[u8], after: u64) -> u64 {
    // A record's index is a little above that of the entry which should be
    // here, so that few places are worth a checksum.
    let through = after + len_u64(bytes.len() / RECORD_HEADER_BYTES);
    let mut synced = 0;
    let mut offset = 0;
    while let Some(index) = bytes
        .get(offset + 8..)
        .and_then(|rest| rest.first_chunk::<8>())
    {
        let plausible = (after..=through).contains(&u64::from_be_bytes(*index));
        if plausible && let Some(record) = parse(&bytes[offset..]) {
            synced = synced.max(record.synced);
        }

        offset += 1;
    }
    synced
}
