use capsid_protocol::session::{Event, Rejection};

use crate::error::{Error, Result};

pub fn attached(event: Event) -> Result<()> {
    match event {
        Event::Attached => Ok(()),
        Event::Error { message } => Err(Error::internal(message)),
        Event::Rejected {
            reason: Rejection::Busy,
        } => Err(Error::conflict("command already attached")),
        Event::Rejected {
            reason: Rejection::Unknown,
        } => Err(Error::not_found(
            "unknown command, boot, or streaming version; command was not executed",
        )),
        Event::Rejected {
            reason: Rejection::OffsetAhead,
        } => Err(Error::invalid("output offset is ahead of the command")),
        _ => Err(Error::internal("unexpected guest attachment response")),
    }
}
