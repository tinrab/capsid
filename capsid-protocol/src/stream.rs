use std::time::Duration;

use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{Error, Result, StreamId, VERSION, conversion::to_usize};

// What one side sends before the other has taken it.
pub const WINDOW_BYTES: usize = bytes_usize(256 * KIB);

pub const MAX_DATA_BYTES: usize = bytes_usize(16 * KIB);

pub const HEADER_BYTES: usize = 9;

// How long a stream without a connection waits for another one.
pub const RESUME_TIMEOUT: Duration = Duration::from_secs(30);

// A stream between the host and the guest outlives the connection that carries
// it, which a snapshot of the VM cuts. The side that opened it connects again,
// and each side sends what the other one hasn't taken yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Open {
    pub version: u32,

    pub stream: StreamId,

    // Whether the stream had a connection before.
    pub resumes: bool,
}

impl Open {
    pub fn new(stream: StreamId, resumes: bool) -> Self {
        Self {
            version: VERSION,
            stream,
            resumes,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != VERSION {
            return Err(Error::invalid("unsupported stream version"));
        }
        Ok(())
    }
}

// What follows `Open` in both directions. The first frame of each side on each
// connection is `Taken`, and data waits for the other side's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Frame {
    // This many bytes follow.
    Data(usize),

    // Nothing follows the bytes sent so far. It counts as one byte.
    End,

    // The bytes of the stream that this side has taken.
    Taken(u64),

    // This side reads no more.
    Stop,

    // Nothing to say. A connection that was cut answers it with a reset.
    Ping,

    // The stream to resume is unknown.
    Gone,
}

impl Frame {
    pub fn encode(self) -> [u8; HEADER_BYTES] {
        let (kind, value) = match self {
            Self::Data(count) => (0, len_u64(count)),
            Self::End => (1, 0),
            Self::Taken(count) => (2, count),
            Self::Stop => (3, 0),
            Self::Ping => (4, 0),
            Self::Gone => (5, 0),
        };
        let mut header = [0; HEADER_BYTES];
        header[0] = kind;
        header[1..].copy_from_slice(&value.to_be_bytes());
        header
    }

    pub fn decode(header: [u8; HEADER_BYTES]) -> Result<Self> {
        let [kind, value @ ..] = header;
        let value = u64::from_be_bytes(value);
        match (kind, value) {
            (0, count) => match to_usize(count, "stream frame length")? {
                count @ 1..=MAX_DATA_BYTES => Ok(Self::Data(count)),
                count => Err(Error::invalid(format!(
                    "stream frame of {count} bytes is empty or exceeds {MAX_DATA_BYTES} bytes"
                ))),
            },
            (1, 0) => Ok(Self::End),
            (2, count) => Ok(Self::Taken(count)),
            (3, 0) => Ok(Self::Stop),
            (4, 0) => Ok(Self::Ping),
            (5, 0) => Ok(Self::Gone),
            _ => Err(Error::invalid("unknown stream frame")),
        }
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_frames_round_trip() -> Result {
        for frame in [
            Frame::Data(1),
            Frame::Data(MAX_DATA_BYTES),
            Frame::End,
            Frame::Taken(u64::MAX),
            Frame::Stop,
            Frame::Ping,
            Frame::Gone,
        ] {
            assert_eq!(Frame::decode(frame.encode())?, frame);
        }
        Ok(())
    }

    #[test]
    fn test_frames_that_no_side_sends_are_refused() {
        for (kind, value) in [(0, 0), (0, len_u64(MAX_DATA_BYTES) + 1), (1, 1), (6, 0)] {
            let mut header = [0; HEADER_BYTES];
            header[0] = kind;
            header[1..].copy_from_slice(&u64::to_be_bytes(value));
            assert!(Frame::decode(header).is_err(), "{kind} {value}");
        }
    }
}
