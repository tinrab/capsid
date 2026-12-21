use std::{io, time::Duration};

use capsid_core::{len_u64, units::KIB};
use capsid_host::with_deadline;
use capsid_model::{
    api::route,
    oidc::{Session, SignInLine, SignInRequest},
    time::UnixMillis,
};
use http_body_util::{BodyExt, Full};
use hyper::{Method, body::Bytes, header::CONTENT_TYPE};

use crate::{Client, Error, Result, client::CONTROL_TIMEOUT, exchange};

// A line carries a session with at most 256 groups of 256 bytes.
const MAX_LINE_BYTES: u64 = 256 * KIB;

impl Client {
    // Signs in through a provider. `shown` gets the line with the code the
    // person approves; the reply is the session with its bearer. The
    // controller holds the request open until then, so it goes to the leader
    // first.
    pub async fn sign_in(
        &self,
        request: &SignInRequest,
        mut shown: impl FnMut(&SignInLine) -> io::Result<()>,
    ) -> Result<(Session, String)> {
        self.seek_leader().await?;
        let request = exchange::build(
            self.request(Method::POST, route::SIGN_IN)
                .header(CONTENT_TYPE, "application/json"),
            Full::new(Bytes::from(serde_json::to_vec(request)?)),
        )?;
        let reply =
            with_deadline(CONTROL_TIMEOUT, "sign-in response", self.exchange(request)).await??;
        if !reply.status().is_success() {
            return Err(reply.rejection().await);
        }

        let mut body = reply.response.into_body();
        let mut pending = Vec::new();
        let mut deadline = CONTROL_TIMEOUT;
        loop {
            let frame = with_deadline(deadline, "sign-in", body.frame())
                .await?
                .ok_or_else(|| Error::busy("the controller ended the sign-in without a session"))?
                .map_err(|error| Error::internal("the sign-in reply failed").with_source(error))?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            pending.extend_from_slice(&data);
            while let Some(end) = pending.iter().position(|byte| *byte == b'\n') {
                let line: SignInLine = serde_json::from_slice(&pending[..end])?;
                pending.drain(..=end);
                match line {
                    SignInLine::Code { expires_at, .. } => {
                        let left = expires_at.as_ms().saturating_sub(UnixMillis::now().as_ms());
                        deadline = Duration::from_millis(left) + CONTROL_TIMEOUT;
                        shown(&line)?;
                    }
                    SignInLine::Session { session, bearer } => return Ok((*session, bearer)),
                    SignInLine::Failed { failure, reason } => {
                        return Err(Error::failure(failure, reason));
                    }
                }
            }

            if len_u64(pending.len()) > MAX_LINE_BYTES {
                return Err(Error::invalid(format!(
                    "a sign-in line is over {} KiB",
                    MAX_LINE_BYTES / KIB
                )));
            }
        }
    }
}
