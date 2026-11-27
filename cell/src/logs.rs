use std::path::Path;

use cell_host::StateLayout;
use cell_model::{
    AttemptId,
    logs::{LogStream, RetainedLog},
};
use cell_protocol::GuestResult;

use crate::error::Result;

pub(crate) fn local(
    root: &Path,
    attempt: AttemptId,
    offset: u64,
    stream: LogStream,
) -> Result<GuestResult> {
    let path = root.attempt(attempt).join(stream.file_name());
    let log = cell_host::read_json_optional::<RetainedLog>(&path)?.unwrap_or_default();
    log.validate()?;
    Ok(log.chunk(offset))
}
