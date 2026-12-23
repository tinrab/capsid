use std::{num::NonZeroU16, time::Duration};

use capsid_core::{
    is_default,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Error, Result, VERSION,
    conversion::{to_u32, to_usize},
};

pub const MAX_PORTS: usize = 16;

// Forwarded streams into one attempt.
pub const MAX_CONNECTIONS: usize = 128;

pub const MAX_DATA_BYTES: usize = bytes_usize(16 * KIB);

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

// How long a guest may take to answer a handshake. One that is captured stands
// still meanwhile, for as long as writing its memory takes.
pub const GUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub const DATA_HEADER_BYTES: usize = 4;

pub const RECEIPT: &[u8; 4] = b"DONE";

// A forwarded stream travels as data frames: a big-endian length, then that
// many bytes. A zero length ends the stream in that direction, and each side
// then sends `RECEIPT` once both directions have ended.
pub fn data_header(count: usize) -> Result<[u8; DATA_HEADER_BYTES]> {
    if count > MAX_DATA_BYTES {
        return Err(Error::invalid(format!(
            "TCP data frame exceeds {MAX_DATA_BYTES} bytes"
        )));
    }
    Ok(to_u32(count, "TCP data frame length")?.to_be_bytes())
}

// The length a data frame header announces; `None` ends the stream.
pub fn data_length(header: [u8; DATA_HEADER_BYTES]) -> Result<Option<usize>> {
    match to_usize(u32::from_be_bytes(header), "TCP data frame length")? {
        0 => Ok(None),
        count if count > MAX_DATA_BYTES => Err(Error::invalid(format!(
            "TCP data frame exceeds {MAX_DATA_BYTES} bytes"
        ))),
        count => Ok(Some(count)),
    }
}

pub fn verify_receipt(receipt: [u8; RECEIPT.len()]) -> Result<()> {
    if receipt != *RECEIPT {
        return Err(Error::invalid("TCP completion receipt does not match"));
    }
    Ok(())
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,

    pub attempt: AttemptId,

    pub port: NonZeroU16,

    // From a TCP attachment, whose caller may run commands in the sandbox and
    // so may reach the ports that it doesn't declare too.
    #[serde(default, skip_serializing_if = "is_default")]
    pub attached: bool,
}

impl Request {
    pub fn new(attempt: AttemptId, port: NonZeroU16) -> Self {
        Self {
            version: VERSION,
            attempt,
            port,
            attached: false,
        }
    }

    pub fn attached(attempt: AttemptId, port: NonZeroU16) -> Self {
        Self {
            attached: true,
            ..Self::new(attempt, port)
        }
    }

    pub fn is_for(&self, attempt: AttemptId) -> bool {
        self.version == VERSION && self.attempt == attempt
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub version: u32,

    pub attempt: AttemptId,

    pub accepted: bool,
}

impl Response {
    pub fn new(attempt: AttemptId, accepted: bool) -> Self {
        Self {
            version: VERSION,
            attempt,
            accepted,
        }
    }

    pub fn verify(&self, attempt: AttemptId) -> Result<()> {
        if self.version != VERSION || self.attempt != attempt || !self.accepted {
            return Err(Error::denied("guest rejected the forwarding handshake"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing;

    use super::*;

    #[test]
    fn test_data_headers_round_trip_and_bound_the_frame() -> testing::Result {
        assert_eq!(data_length(data_header(0)?)?, None);
        assert_eq!(
            data_length(data_header(MAX_DATA_BYTES)?)?,
            Some(MAX_DATA_BYTES)
        );
        assert!(data_header(MAX_DATA_BYTES + 1).is_err());
        assert!(data_length(to_u32(MAX_DATA_BYTES + 1, "length")?.to_be_bytes()).is_err());
        assert!(verify_receipt(*RECEIPT).is_ok());
        assert!(verify_receipt(*b"DONT").is_err());
        Ok(())
    }

    #[test]
    fn test_responses_verify_version_attempt_and_acceptance() {
        let (a, b) = (AttemptId::new(), AttemptId::new());
        assert!(Response::new(a, true).verify(a).is_ok());
        assert!(Response::new(a, false).verify(a).is_err());
        assert!(Response::new(b, true).verify(a).is_err());
        let mut stale = Response::new(a, true);
        stale.version = VERSION - 1;
        assert!(stale.verify(a).is_err());
    }
}
