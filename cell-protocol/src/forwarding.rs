use std::{num::NonZeroU16, time::Duration};

use serde::{Deserialize, Serialize};

use crate::{AttemptId, Error, Result, VERSION};

pub const MAX_PORTS: usize = 16;

pub const MAX_CONNECTIONS: usize = 16;

pub const MAX_DATA_BYTES: usize = 16 * 1024;

pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

pub const RECEIPT: &[u8; 4] = b"DONE";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,

    pub attempt: AttemptId,

    pub port: NonZeroU16,
}

impl Request {
    pub fn new(attempt: AttemptId, port: NonZeroU16) -> Self {
        Self {
            version: VERSION,
            attempt,
            port,
        }
    }

    pub fn is_for(&self, attempt: AttemptId) -> bool {
        self.version == VERSION && self.attempt == attempt
    }
}

#[derive(Debug, Serialize, Deserialize)]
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
            return Err(Error::Rejected);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
