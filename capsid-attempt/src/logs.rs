use std::{fs, time::Duration};

use capsid_core::IgnoreNotFound as _;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, Validate,
    logs::{LogStream, RetainedLog},
};
use capsid_protocol::GuestResult;
use serde::{Deserialize, Serialize};

// How long the files of an ended attempt wait for a sink that is slow or away.
const EXPORT_GRACE: Duration = Duration::from_secs(30);

pub fn local(
    root: &StateRoot,
    attempt: AttemptId,
    offset: u64,
    stream: LogStream,
) -> Result<GuestResult> {
    let path = root.attempt(attempt).log(stream);
    let log = capsid_host::read_json_optional::<RetainedLog>(&path)?.unwrap_or_default();
    log.validate()?;
    Ok(log.chunk(offset))
}

// How far an attempt's output was sent to a log sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exported {
    // `None` if there is no sink.
    pub offset: Option<u64>,

    // Nothing more will come.
    pub ended: bool,
}

impl Exported {
    pub fn nowhere(ended: bool) -> Self {
        Self {
            offset: None,
            ended,
        }
    }

    pub fn until(offset: u64, ended: bool) -> Self {
        Self {
            offset: Some(offset),
            ended,
        }
    }

    pub fn load(root: &StateRoot, attempt: AttemptId) -> Result<Option<Self>> {
        Ok(capsid_host::read_json_optional(
            &root.attempt(attempt).log_export(),
        )?)
    }

    // Does nothing if it is known already, or the attempt's files are gone.
    pub fn store(self, root: &StateRoot, attempt: AttemptId) -> Result<()> {
        let directory = root.attempt(attempt);
        if directory.try_exists()? && Self::load(root, attempt)? != Some(self) {
            capsid_host::atomic_json(&directory.log_export(), &self)?;
        }
        Ok(())
    }
}

// Whether the output of an ended attempt is still to be sent somewhere.
pub fn awaits_export(root: &StateRoot, attempt: AttemptId) -> Result<bool> {
    if Exported::load(root, attempt)?.is_some_and(|exported| exported.ended) {
        return Ok(false);
    }

    let log = root.attempt(attempt).log(LogStream::Application);
    let Some(written) = fs::metadata(log).ignore_not_found()? else {
        return Ok(false);
    };
    Ok(written
        .modified()?
        .elapsed()
        .is_ok_and(|age| age < EXPORT_GRACE))
}
