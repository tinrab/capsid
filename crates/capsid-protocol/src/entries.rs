// Bodies of ledger entries: a sequence of frames, each a big-endian `u32`
// length and that many bytes. Unlike `capsid-core`'s frames, a frame may be
// empty, since an entry may hold nothing.
//
// A message between workers about a ledger or a replica is the same: its
// first frame is the JSON of the request or the answer, and the frames after
// it are the bytes that one carries.

use capsid_core::{len_u64, units::MIB};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    Error, Result,
    conversion::{to_u32, to_usize},
};

pub const CONTENT_TYPE: &str = "application/x-capsid-entries";

const HEADER_BYTES: usize = 4;

// The most a message's JSON may hold: where a thousand shards stand, each with
// what its holder says of itself.
const MAX_HEAD_BYTES: u64 = 8 * MIB;

pub fn encode(frames: &[impl AsRef<[u8]>]) -> Result<Vec<u8>> {
    let mut encoded = Vec::with_capacity(
        frames
            .iter()
            .map(|frame| frame.as_ref().len() + HEADER_BYTES)
            .sum(),
    );
    for frame in frames {
        push(&mut encoded, frame.as_ref())?;
    }
    Ok(encoded)
}

fn push(encoded: &mut Vec<u8>, frame: &[u8]) -> Result<()> {
    let length = to_u32(frame.len(), "a frame's length")?;
    encoded.extend_from_slice(&length.to_be_bytes());
    encoded.extend_from_slice(frame);
    Ok(())
}

// Splits a body into its frames: at most `max_frames`, which together hold
// at most `max_bytes`.
pub fn decode(mut body: &[u8], max_frames: usize, max_bytes: u64) -> Result<Vec<Vec<u8>>> {
    let mut frames = Vec::new();
    let mut total: u64 = 0;
    while !body.is_empty() {
        if frames.len() == max_frames {
            return Err(Error::invalid(format!(
                "a body holds at most {max_frames} entries"
            )));
        }

        let Some((header, rest)) = body.split_first_chunk::<HEADER_BYTES>() else {
            return Err(Error::invalid("a body ends inside a frame's length"));
        };
        let length = u32::from_be_bytes(*header);
        total += u64::from(length);
        if total > max_bytes {
            return Err(Error::invalid(format!(
                "a body's entries hold at most {max_bytes} bytes"
            )));
        }

        let length = to_usize(length, "a frame's length")?;
        if rest.len() < length {
            return Err(Error::invalid("a body ends inside a frame"));
        }

        let (frame, rest) = rest.split_at(length);
        frames.push(frame.to_vec());
        body = rest;
    }
    Ok(frames)
}

pub fn encode_message<T: Serialize>(head: &T, bodies: &[impl AsRef<[u8]>]) -> Result<Vec<u8>> {
    let head = serde_json::to_vec(head)?;
    let mut encoded = Vec::with_capacity(
        head.len()
            + HEADER_BYTES
            + bodies
                .iter()
                .map(|body| body.as_ref().len() + HEADER_BYTES)
                .sum::<usize>(),
    );
    push(&mut encoded, &head)?;
    for body in bodies {
        push(&mut encoded, body.as_ref())?;
    }
    Ok(encoded)
}

pub fn decode_message<T: DeserializeOwned>(encoded: &[u8]) -> Result<(T, Vec<Vec<u8>>)> {
    let mut frames = decode(encoded, usize::MAX, u64::MAX)?;
    if frames.is_empty() {
        return Err(Error::invalid("a message between workers is empty"));
    }

    let head = frames.remove(0);
    if len_u64(head.len()) > MAX_HEAD_BYTES {
        return Err(Error::invalid(format!(
            "a message's JSON exceeds {MAX_HEAD_BYTES} bytes"
        )));
    }
    Ok((serde_json::from_slice(&head)?, frames))
}
