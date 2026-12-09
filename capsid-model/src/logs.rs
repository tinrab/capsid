use capsid_core::len_u64;
use capsid_protocol::GuestResult;
use serde::{Deserialize, Serialize};

use crate::{
    Validate,
    error::{Error, Result},
};

pub const LOG_CAPACITY: usize = capsid_protocol::LOG_RETENTION_BYTES;

pub const COMPLETION_RETENTION: usize = 128;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogStream {
    #[default]
    Application,

    Serial,
}

impl LogStream {
    pub fn selected(serial: bool) -> Self {
        if serial {
            Self::Serial
        } else {
            Self::Application
        }
    }

    pub fn file_name(self) -> &'static str {
        match self {
            Self::Application => "application-log.json",
            Self::Serial => "serial-log.json",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedLog {
    pub start: u64,

    pub end: u64,

    #[serde(with = "capsid_core::encoding")]
    pub bytes: Vec<u8>,
}

impl RetainedLog {
    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        if offset < self.end {
            return Err(Error::internal("log offsets moved backwards"));
        }

        if offset > self.end {
            self.bytes.clear();
            self.start = offset;
        }

        self.end = offset
            .checked_add(len_u64(bytes.len()))
            .ok_or_else(|| Error::internal("log offset overflow"))?;
        if bytes.len() >= LOG_CAPACITY {
            self.bytes.clear();
            self.bytes
                .extend_from_slice(&bytes[bytes.len() - LOG_CAPACITY..]);
        } else {
            let discard = (self.bytes.len() + bytes.len()).saturating_sub(LOG_CAPACITY);
            self.bytes.drain(..discard);
            self.bytes.extend_from_slice(bytes);
        }

        self.start = self.end - len_u64(self.bytes.len());
        Ok(())
    }

    pub fn chunk(&self, requested: u64) -> GuestResult {
        let length = self.bytes.len();
        // The window holds the bytes from `start` to `end`.
        let index = usize::try_from(requested.saturating_sub(self.start))
            .map_or(length, |index| index.min(length));
        let offset = self.start + len_u64(index);
        let count = (length - index).min(capsid_protocol::MAX_LOG_CHUNK);
        GuestResult::Logs {
            offset,
            next_offset: offset + len_u64(count),
            truncated: requested < self.start,
            bytes: self.bytes[index..index + count].to_vec(),
        }
    }
}

impl Validate for RetainedLog {
    fn validate(&self) -> Result<()> {
        if self.bytes.len() > LOG_CAPACITY
            || self.start.checked_add(len_u64(self.bytes.len())) != Some(self.end)
        {
            return Err(Error::invalid("invalid retained log window"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_retained_log_bounds_memory_and_reports_lost_history() -> Result {
        let mut log = RetainedLog::default();
        log.append(0, &vec![1; LOG_CAPACITY + 7])?;
        assert_eq!(
            (log.start, log.end, log.bytes.len()),
            (7, len_u64(LOG_CAPACITY) + 7, LOG_CAPACITY)
        );
        assert!(matches!(
            log.chunk(0),
            GuestResult::Logs {
                offset: 7,
                truncated: true,
                ..
            }
        ));
        log.append(log.end + 100, b"gap")?;
        assert_eq!(log.bytes, b"gap");
        assert!(log.append(0, b"stale").is_err());
        Ok(())
    }
}
