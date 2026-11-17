use std::time::Duration;

use cell_model::AttemptId;
use cell_protocol::{
    copy, ports,
    session::{self, Event, Rejection},
};
use tokio::net::UnixStream;

use super::Channel;
use crate::{
    error::{Error, Result},
    host, net,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) enum CopyOpening {
    Ready(UnixStream),

    Answered(copy::Response),
}

impl Channel {
    // Attaches to a running command's session; output bytes follow at once.
    pub(crate) async fn attach_session(
        &self,
        attempt: AttemptId,
        exec_id: String,
        offset: u64,
    ) -> Result<UnixStream> {
        host::with_deadline(HANDSHAKE_TIMEOUT, "guest session attachment", async {
            let mut guest = self.connect_async(ports::SESSION).await?;
            net::write_frame(
                &mut guest,
                &session::Attach {
                    version: cell_protocol::VERSION,
                    attempt_id: attempt.to_string(),
                    exec_id,
                    offset,
                },
            )
            .await?;
            attached(net::read_frame(&mut guest).await?)?;
            Ok::<_, Error>(guest)
        })
        .await?
    }

    // Opens a copy. A completed copy is acknowledged here, so a later retry
    // of the same request finds no receipt left to deliver.
    pub(crate) async fn open_copy(
        &self,
        attempt: AttemptId,
        request_id: String,
        action: copy::Action,
    ) -> Result<CopyOpening> {
        host::with_deadline(HANDSHAKE_TIMEOUT, "guest copy handshake", async {
            let mut guest = self.connect_async(ports::COPY).await?;
            net::write_frame(
                &mut guest,
                &copy::Request {
                    version: cell_protocol::VERSION,
                    attempt_id: attempt.to_string(),
                    request_id: request_id.clone(),
                    action,
                },
            )
            .await?;
            let response: copy::Response = net::read_frame(&mut guest).await?;
            match &response {
                copy::Response::Ready => return Ok(CopyOpening::Ready(guest)),
                copy::Response::Complete { receipt } => {
                    if receipt.request_id != request_id {
                        return Err(Error::internal("copy receipt identity mismatch"));
                    }

                    net::write_frame(
                        &mut guest,
                        &copy::Ack {
                            request_id: receipt.request_id.clone(),
                        },
                    )
                    .await?;
                }
                copy::Response::Rejected { .. } | copy::Response::Uncertain { .. } => {}
            }
            Ok::<_, Error>(CopyOpening::Answered(response))
        })
        .await?
    }
}

pub(crate) fn attached(event: Event) -> Result<()> {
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
