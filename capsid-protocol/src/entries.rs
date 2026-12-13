// Bodies of ledger entries: a sequence of frames, each a big-endian `u32`
// length and that many bytes. Unlike `capsid-core`'s frames, a frame may be
// empty, since an entry may hold nothing.
//
// A message between workers about a ledger is the same: its first frame is
// the JSON of the call or the answer, and the frames after it are the
// bytes the call or the answer carries.

use capsid_core::{len_u64, units::MIB};
use serde::{Serialize, de::DeserializeOwned};

use crate::{Error, Result};

pub const CONTENT_TYPE: &str = "application/x-capsid-entries";

const HEADER_BYTES: usize = 4;

// The most a message's JSON may hold.
const MAX_HEAD_BYTES: u64 = MIB;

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
    let length =
        u32::try_from(frame.len()).map_err(|_| Error::invalid("a frame holds less than 4 GiB"))?;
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

        let length =
            usize::try_from(length).map_err(|_| Error::invalid("a frame is longer than memory"))?;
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
        return Err(Error::invalid("a ledger message is empty"));
    }

    let head = frames.remove(0);
    if len_u64(head.len()) > MAX_HEAD_BYTES {
        return Err(Error::invalid("a ledger message's JSON exceeds 1 MiB"));
    }
    Ok((serde_json::from_slice(&head)?, frames))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn test_frames_round_trip_with_empty_ones() -> Result {
        let frames: Vec<&[u8]> = vec![b"one", b"", b"three"];
        let encoded = encode(&frames)?;
        assert_eq!(&encoded[..7], &[0, 0, 0, 3, b'o', b'n', b'e']);
        assert_eq!(decode(&encoded, 3, 8)?, frames);
        assert!(decode(&encoded, 3, 7).is_err());
        assert!(decode(&encoded, 2, 8).is_err());
        assert!(decode(&encoded[..encoded.len() - 1], 3, 8).is_err());
        assert!(decode(&encoded[..2], 3, 8).is_err());
        assert_eq!(decode(&[], 3, 8)?, Vec::<Vec<u8>>::new());
        Ok(())
    }

    #[test]
    fn test_a_message_carries_its_json_then_its_bodies() -> Result {
        let encoded = encode_message(&json!({"call": "tail"}), &[b"x".to_vec()])?;
        let (head, bodies): (Value, _) = decode_message(&encoded)?;
        assert_eq!(head, json!({"call": "tail"}));
        assert_eq!(bodies, vec![b"x".to_vec()]);
        assert!(decode_message::<Value>(&[]).is_err());
        Ok(())
    }
}
