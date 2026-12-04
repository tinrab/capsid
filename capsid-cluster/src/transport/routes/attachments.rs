use std::sync::Arc;

use capsid_attachment::{Access, AttachmentPoll, Claimed, PREPARE_TTL, Target, direct::Handshake};
use capsid_cluster_protocol::{ATTACHMENT_PROTOCOL, Claim, Route};
use capsid_cluster_registry::Moment;
use capsid_error::{Error, Result};
use capsid_host::{
    diagnostic,
    net::{self, hop, read_frame},
};
use capsid_identity::PeerDigest;
use capsid_model::cluster::WorkerSession;
use capsid_protocol::ErrorReport;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    http::{Request, Response, StatusCode},
    upgrade::{OnUpgrade, Upgraded},
};
use hyper_util::rt::TokioIo;
use tokio::io::DuplexStream;

use crate::{
    dispatch::AttachmentCheck,
    transport::{
        Connection,
        routes::{
            CHECK_INTERVAL, JSON, UPGRADE_TIMEOUT, body, json, parse, respond, switching_protocols,
        },
    },
};

pub(crate) async fn serve(
    mut request: Request<Incoming>,
    route: Route,
    peer: Option<PeerDigest>,
    connection: Connection,
) -> Result<Response<Full<Bytes>>> {
    let peer = connection.admit(route, peer).await?;
    let upgrade = hyper::upgrade::on(&mut request);
    let upgrading = hop::requests_upgrade(request.headers(), ATTACHMENT_PROTOCOL);
    let bytes = body(request, route).await?;
    let (session, claim) = if route == Route::Attachments {
        let poll: AttachmentPoll = parse(&bytes, "invalid attachment poll")?;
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
    let (certificate, broker, epoch) = (
        peer.clone(),
        Arc::clone(&connection.attachments),
        connection.epoch,
    );
    let (tickets, claimed) = connection
        .registry(move |registry| {
            registry.with_execution(&certificate, session, epoch, Moment::now()?, |report| {
                match claim {
                    Some(claim) => Ok((Vec::new(), Some(broker.claim(claim)?))),
                    None => Ok((broker.poll(session, report)?, None)),
                }
            })
        })
        .await?;
    let Some(claimed) = claimed else {
        return Ok(respond(StatusCode::OK, Bytes::from(json(&tickets)?), JSON));
    };
    let tasks = connection.attachments.tasks.clone();
    let attachment = Attachment {
        connection,
        peer,
        session,
    };
    tasks.spawn(attachment.run(claimed, upgrade));
    switching_protocols(ATTACHMENT_PROTOCOL)
}

struct Attachment {
    connection: Connection,
    peer: PeerDigest,
    session: WorkerSession,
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
        let prepared = capsid_host::with_deadline(
            PREPARE_TTL,
            "attachment preparation",
            read_frame(&mut wire),
        );
        let handshake = tokio::select! {
            () = cancel.cancelled() => return,
            result = prepared => result,
        };
        let handshake: Handshake = match handshake
            .map_err(Error::from)
            .and_then(|result| Ok(result?))
        {
            Ok(handshake) => handshake,
            Err(error) => {
                diagnostic::error!(
                    "remote attachment {} {}: preparation report: {}",
                    target.node,
                    target.attempt,
                    error.report()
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

        let (channel, mut relay) = tokio::io::duplex(net::RELAY_BUFFER_BYTES);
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
            diagnostic::error!(
                "remote attachment {} {}: {}",
                target.node,
                target.attempt,
                error.report()
            );
        }
    }

    async fn monitor(&self, target: &Target, access: Access) -> Result<()> {
        let connection = &self.connection;
        loop {
            let (certificate, session, epoch) = (self.peer.clone(), self.session, connection.epoch);
            connection
                .registry(move |registry| {
                    registry.with_execution(
                        &certificate,
                        session,
                        epoch,
                        Moment::now()?,
                        |_| Ok(()),
                    )
                })
                .await?;
            connection
                .call(AttachmentCheck {
                    target: target.clone(),
                    access,
                })
                .await?;
            tokio::time::sleep(CHECK_INTERVAL).await;
        }
    }
}

async fn relay_wire(wire: &mut TokioIo<Upgraded>, relay: &mut DuplexStream) -> Result<()> {
    net::copy(wire, relay).await?;
    Ok(())
}
