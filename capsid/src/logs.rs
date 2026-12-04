use std::path::Path;

use capsid_host::StateLayout;
use capsid_model::{
    AttemptId,
    logs::{LogStream, RetainedLog},
};
use capsid_protocol::GuestResult;

use crate::error::Result;

pub(crate) fn local(
    root: &Path,
    attempt: AttemptId,
    offset: u64,
    stream: LogStream,
) -> Result<GuestResult> {
    let path = root.attempt(attempt).join(stream.file_name());
    let log = capsid_host::read_json_optional::<RetainedLog>(&path)?.unwrap_or_default();
    log.validate()?;
    Ok(log.chunk(offset))
}
