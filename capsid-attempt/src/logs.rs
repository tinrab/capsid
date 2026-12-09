use std::path::Path;

use capsid_error::Result;
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, Validate,
    logs::{LogStream, RetainedLog},
};
use capsid_protocol::GuestResult;

pub fn local(
    root: &Path,
    attempt: AttemptId,
    offset: u64,
    stream: LogStream,
) -> Result<GuestResult> {
    let path = root.attempt(attempt).log(stream);
    let log = capsid_host::read_json_optional::<RetainedLog>(&path)?.unwrap_or_default();
    log.validate()?;
    Ok(log.chunk(offset))
}
