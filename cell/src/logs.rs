use std::{io, path::Path};

use cell_model::AttemptId;
use cell_protocol::GuestResult;
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    host::{self, StateLayout},
};

pub const LOG_CAPACITY: usize = cell_protocol::LOG_RETENTION_BYTES;

pub const COMPLETION_RETENTION: usize = 128;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogStream {
    #[default]
    Application,

    Serial,
}

impl LogStream {
    pub(crate) fn selected(serial: bool) -> Self {
        if serial {
            Self::Serial
        } else {
            Self::Application
        }
    }

    pub(crate) fn file_name(self) -> &'static str {
        match self {
            Self::Application => "application-log.json",
            Self::Serial => "serial-log.json",
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedLog {
    pub start: u64,

    pub end: u64,

    #[serde(with = "cell_protocol::encoding")]
    pub bytes: Vec<u8>,
}

impl RetainedLog {
    pub fn validate(&self) -> Result<()> {
        if self.bytes.len() > LOG_CAPACITY
            || self.start.checked_add(self.bytes.len() as u64) != Some(self.end)
        {
            return Err(Error::invalid("invalid retained log window"));
        }
        Ok(())
    }

    pub fn append(&mut self, offset: u64, bytes: &[u8]) -> Result<()> {
        if offset < self.end {
            return Err(Error::internal("log offsets moved backwards"));
        }

        if offset > self.end {
            self.bytes.clear();
            self.start = offset;
        }

        self.end = offset
            .checked_add(bytes.len() as u64)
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

        self.start = self.end - self.bytes.len() as u64;
        Ok(())
    }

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

pub(crate) fn local(
    root: &Path,
    attempt: AttemptId,
    offset: u64,
    stream: LogStream,
) -> Result<GuestResult> {
    let path = root.attempt(attempt).join(stream.file_name());
    let log = match host::read_json::<RetainedLog>(&path) {
        Ok(log) => log,
        Err(error) if error.kind() == io::ErrorKind::NotFound => RetainedLog::default(),
        Err(error) => return Err(error.into()),
    };
    log.validate()?;
    Ok(log.chunk(offset))
}
