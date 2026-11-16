use std::{sync::Arc, time::Duration};

use axum::{
    body::Bytes,
    http::{HeaderMap, Request, Response, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, upgrade::OnUpgrade};
use hyper_util::rt::TokioIo;
use tokio::io::DuplexStream;

use super::{parse, require_peer};
use crate::{
    cluster::{
        attachments::{
            Access, Claim, Claimed, PREPARE_TTL, PROTOCOL, Poll, Target, direct::Handshake,
        },
        dispatch,
        registry::Registry,
        sessions::Session,
        transport::{Context, HttpError, Route},
    },
    error::{Error, Result},
    host,
    net::read_frame,
};

const UPGRADE_TIMEOUT: Duration = Duration::from_secs(3);

const CHECK_INTERVAL: Duration = Duration::from_secs(1);

const RELAY_BUFFER_BYTES: usize = 8192;

pub(crate) async fn serve(
    mut request: Request<Incoming>,
    route: Route,
    peer: Option<String>,
    context: Context,
) -> Result<Response<Full<Bytes>>> {
    let upgrade = hyper::upgrade::on(&mut request);
    let upgrading = upgrades(request.headers());
    let bytes = Limited::new(request.into_body(), route.request_limit())
        .collect()
        .await
        .map_err(HttpError::Body)?
        .to_bytes();
    let peer = require_peer(peer)?;
    let (session, claim) = if route == Route::Attachments {
        let poll: Poll = parse(&bytes, "invalid attachment poll")?;
        (poll.session, None)
    } else {
        let claim: Claim = parse(&bytes, "invalid attachment claim")?;
        if !upgrading {
            return Err(Error::invalid(
                "attachment requires the worker upgrade protocol",
            ));
        }
        (claim.session, Some(claim))
    };
    let (root, identity, certificate, broker) = (
        Arc::clone(&context.root),
        Arc::clone(&context.identity),
        peer.clone(),
        Arc::clone(&context.attachments),
    );
    let epoch = context.epoch;
    let (bytes, claimed) = context
        .operations
        .run(move || {
            Registry::open(&root.join("cluster"), &identity)?.with_execution(
                &certificate,
                session,
                epoch,
                |report| match claim {
                    Some(claim) => Ok((Vec::new(), Some(broker.claim(claim)?))),
                    None => Ok((broker.poll(session, report)?, None)),
                },
            )
        })
        .await?;
    let Some(claimed) = claimed else {
        return Ok(Response::new(Full::new(Bytes::from(bytes))));
    };
    let attachment = Attachment {
        context,
        peer,
        session,
    };
    let tasks = attachment.context.attachments.tasks.clone();
    tasks.spawn(attachment.run(claimed, upgrade));
    Ok(Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", PROTOCOL)
        .body(Full::new(Bytes::new()))
        .map_err(HttpError::from)?)
}

fn upgrades(headers: &HeaderMap) -> bool {
    headers
        .get("upgrade")
        .is_some_and(|value| value == PROTOCOL)
        && headers
            .get("connection")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
}

struct Attachment {
    context: Context,
    peer: String,
    session: Session,
}

impl Attachment {
    async fn run(self, claimed: Claimed, upgrade: OnUpgrade) {
        let Claimed {
            target,
            access,
            response,
            cancel,
        } = claimed;
        let Ok(Ok(upgraded)) = tokio::time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
            let _ = response.send(Err(Error::busy(
                "worker attachment upgrade failed; the operation was not started",
            )));
            return;
        };
        let mut wire = TokioIo::new(upgraded);
        // The worker claims transport before preparing, then reports the preparation result.
        let handshake = tokio::select! {
            () = cancel.cancelled() => return,
            result = host::with_deadline(PREPARE_TTL, "attachment preparation", read_frame(&mut wire)) => result,
        };
        let handshake: Handshake = match handshake
            .map_err(Error::from)
            .and_then(|result| Ok(result?))
        {
            Ok(handshake) => handshake,
            Err(error) => {
                eprintln!(
                    "remote attachment {} {}: preparation report: {error}",
                    target.node, target.attempt
                );
                let _ = response.send(Err(Error::busy(
                        "worker attachment closed before preparation was reported; command outcome may be uncertain",
                    )));
                return;
            }
        };
        if let Some(failure) = handshake.failure {
            let _ = response.send(Err(failure.error()));
            return;
        }

        let (channel, mut relay) = tokio::io::duplex(RELAY_BUFFER_BYTES);
        if response.send(Ok(channel)).is_err() {
            return;
        }

        let result = tokio::select! {
            () = cancel.cancelled() => Ok(()),
            result = self.monitor(&target, access) => result,
            result = relay_wire(&mut wire, &mut relay) => result,
        };
        if let Err(error) = result {
            cancel.cancel();
            eprintln!(
                "remote attachment {} {}: {error}",
                target.node, target.attempt
            );
        }
    }

    async fn monitor(&self, target: &Target, access: Access) -> Result<()> {
        loop {
            let context = &self.context;
            let (root, identity, certificate, owner, target) = (
                Arc::clone(&context.root),
                Arc::clone(&context.identity),
                self.peer.clone(),
                Arc::clone(&context.execution),
                target.clone(),
            );
            let (session, epoch) = (self.session, context.epoch);
            context
                .operations
                .run(move || {
                    Registry::open(&root.join("cluster"), &identity)?.with_execution(
                        &certificate,
                        session,
                        epoch,
                        |_| Ok(()),
                    )?;
                    owner
                        .get()
                        .ok_or_else(|| Error::busy("attachment owner is unavailable"))?
                        .call(dispatch::Request::AttachmentCheck { target, access })?;
                    Ok(())
                })
                .await?;
            tokio::time::sleep(CHECK_INTERVAL).await;
        }
    }
}

async fn relay_wire(
    wire: &mut TokioIo<hyper::upgrade::Upgraded>,
    relay: &mut DuplexStream,
) -> Result<()> {
    tokio::io::copy_bidirectional_with_sizes(wire, relay, RELAY_BUFFER_BYTES, RELAY_BUFFER_BYTES)
        .await?;
    Ok(())
}
