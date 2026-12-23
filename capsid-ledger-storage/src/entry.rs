// How a ledger entry sits in the segment log: the length of its stamp as a
// big-endian `u32`, the stamp as JSON, then the entry's bytes. The segment
// log records the index and the generation itself.

use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_model::{
    RequestId,
    ledger::{EntryHeader, EntryKind, Writer},
    time::UnixMillis,
};
use capsid_segment_log::Entry;
use serde::{Deserialize, Serialize};

const LENGTH_BYTES: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Stamp {
    pub epoch: u64,

    pub kind: EntryKind,

    pub writer: Writer,

    pub request_id: RequestId,

    pub committed_at: UnixMillis,
}

impl Stamp {
    // The stamp an entry was read back with.
    pub(crate) fn of(header: &EntryHeader) -> Self {
        Self {
            epoch: header.epoch,
            kind: header.kind,
            writer: header.writer,
            request_id: header.request_id,
            committed_at: header.committed_at,
        }
    }

    // The holder of the claim once this entry is applied.
    pub(crate) fn holder(&self) -> Option<Writer> {
        match self.kind {
            EntryKind::Claim => Some(self.writer),
            EntryKind::Release => None,
            EntryKind::Data => (self.epoch > 0).then_some(self.writer),
        }
    }
}

pub(crate) fn encode(stamp: &Stamp, data: &[u8]) -> Result<Vec<u8>> {
    let encoded = serde_json::to_vec(stamp)?;
    let length = u32::try_from(encoded.len())?;
    let mut entry = Vec::with_capacity(LENGTH_BYTES + encoded.len() + data.len());
    entry.extend_from_slice(&length.to_be_bytes());
    entry.extend_from_slice(&encoded);
    entry.extend_from_slice(data);
    Ok(entry)
}

pub(crate) fn stamp(entry: &Entry) -> Result<Stamp> {
    Ok(split(entry)?.0)
}

fn split(entry: &Entry) -> Result<(Stamp, &[u8])> {
    let damaged = || Error::corrupt(format!("ledger entry {} is damaged", entry.index));
    let (length, rest) = entry
        .data
        .split_first_chunk::<LENGTH_BYTES>()
        .ok_or_else(damaged)?;
    let length = usize::try_from(u32::from_be_bytes(*length))?;
    if rest.len() < length {
        return Err(damaged());
    }

    let (stamp, data) = rest.split_at(length);
    let stamp = serde_json::from_slice(stamp).map_err(|error| damaged().with_source(error))?;
    Ok((stamp, data))
}

// The entry as readers see it: its header, and its bytes.
pub(crate) fn decode(entry: &Entry) -> Result<(EntryHeader, Vec<u8>)> {
    let (stamp, data) = split(entry)?;
    Ok((
        EntryHeader {
            index: entry.index,
            generation: entry.generation,
            epoch: stamp.epoch,
            kind: stamp.kind,
            writer: stamp.writer,
            request_id: stamp.request_id,
            committed_at: stamp.committed_at,
            size_bytes: len_u64(data.len()),
        },
        data.to_vec(),
    ))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_an_entry_keeps_its_stamp_and_bytes() -> Result {
        let stamp = Stamp {
            epoch: 3,
            kind: EntryKind::Data,
            writer: Writer::Operator,
            request_id: RequestId::new(),
            committed_at: UnixMillis::from_ms(7),
        };
        let entry = Entry {
            index: 4,
            generation: 2,
            data: encode(&stamp, b"bytes")?,
        };
        let (header, data) = decode(&entry)?;
        assert_eq!(data, b"bytes");
        assert_eq!((header.index, header.generation, header.epoch), (4, 2, 3));
        assert_eq!(header.size_bytes, 5);
        assert_eq!(self::stamp(&entry)?, stamp);
        assert_eq!(stamp.holder(), Some(Writer::Operator));

        let damaged = Entry {
            data: vec![0, 0, 1, 0, b'{'],
            ..entry
        };
        assert!(decode(&damaged).is_err());
        Ok(())
    }
}
