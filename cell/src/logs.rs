//! Bounded application and serial output, independent of host process management.

use std::io;
#[cfg(target_os = "linux")]
use std::path::Path;

use cell_protocol::GuestResult;
use serde::{Deserialize, Serialize};

#[cfg(target_os = "linux")]
use crate::{domain::AttemptId, host};

/// Maximum retained bytes for each application or serial log.
pub const LOG_CAPACITY: usize = cell_protocol::LOG_RETENTION_BYTES;
/// Number of automatic and service completions retaining bounded output tails.
pub const COMPLETION_RETENTION: usize = 128;

/// Byte offsets and retained output published atomically together.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedLog {
    /// Offset of the first retained byte.
    pub start: u64,
    /// Offset after the last retained byte.
    pub end: u64,
    /// Bounded retained history.
    pub bytes: Vec<u8>,
}

impl RetainedLog {
    /// Validate a serialized window before using externally stored offsets.
    pub fn validate(&self) -> io::Result<()> {
        if self.bytes.len() > LOG_CAPACITY
            || self.start.checked_add(self.bytes.len() as u64) != Some(self.end)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid retained log window",
            ));
        }
        Ok(())
    }
    /// Append output with its source offset, exposing gaps instead of inventing bytes.
    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        if offset < self.end {
            return Err(io::Error::other("log offsets moved backwards"));
        }
        if offset > self.end {
            self.bytes.clear();
            self.start = offset;
        }
        self.end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("log offset overflow"))?;
        if bytes.len() >= LOG_CAPACITY {
            self.bytes.clear();
            self.bytes
                .extend_from_slice(&bytes[bytes.len() - LOG_CAPACITY..]);
        } else {
            let discard = (self.bytes.len() + bytes.len()).saturating_sub(LOG_CAPACITY);
            self.bytes.drain(..discard);
            self.bytes.extend_from_slice(bytes);
        }
        self.start = self.end - self.bytes.len() as u64;
        Ok(())
    }

    /// Read a bounded chunk, indicating whether earlier requested bytes were lost.
    pub fn chunk(&self, requested: u64) -> GuestResult {
        let offset = requested.clamp(self.start, self.end);
        let count = ((self.end - offset) as usize).min(cell_protocol::MAX_LOG_CHUNK);
        let index = (offset - self.start) as usize;
        GuestResult::Logs {
            offset,
            next_offset: offset + count as u64,
            truncated: requested < self.start,
            bytes: self.bytes[index..index + count].to_vec(),
        }
    }
}

/// A chunk of a local attempt's application or serial output, from `offset`.
/// `api::select` decides that an attempt's output is local and that the
/// attempt belongs to its instance; an attempt that has not started yet has
/// no output.
#[cfg(target_os = "linux")]
pub(crate) fn local(
    root: &Path,
    attempt: AttemptId,
    offset: u64,
    serial: bool,
) -> io::Result<GuestResult> {
    let name = if serial {
        "serial-log.json"
    } else {
        "application-log.json"
    };
    let path = root.join("attempts").join(attempt.to_string()).join(name);
    let log = match host::read_json::<RetainedLog>(&path) {
        Ok(log) => log,
        Err(error) if error.kind() == io::ErrorKind::NotFound => RetainedLog::default(),
        Err(error) => return Err(error),
    };
    log.validate()?;
    Ok(log.chunk(offset))
}
