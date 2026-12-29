use std::num::NonZeroU64;

use uuid::Uuid;

use crate::error::{Error, Result};

// Parses a `UUID:REVISION` reference to one revision of a stored record.
pub(crate) fn parse(value: &str, kind: &str) -> Result<(Uuid, NonZeroU64)> {
    let (id, revision) = value
        .split_once(':')
        .ok_or_else(|| Error::invalid("expected UUID:REVISION"))?;
    let id = Uuid::parse_str(id).map_err(|error| {
        Error::invalid(format!("invalid {kind} reference identity")).with_source(error)
    })?;
    let revision = revision.parse::<NonZeroU64>().map_err(|error| {
        Error::invalid(format!("invalid {kind} reference revision")).with_source(error)
    })?;
    if !is_valid(id, revision) {
        return Err(Error::invalid(format!("invalid {kind} reference")));
    }
    Ok((id, revision))
}

// The store keeps revisions as SQLite integers.
pub(crate) fn is_valid(id: Uuid, revision: NonZeroU64) -> bool {
    !id.is_nil() && i64::try_from(revision.get()).is_ok()
}
