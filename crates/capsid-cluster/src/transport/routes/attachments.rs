use std::sync::Arc;

use capsid_attachment::{Access, Claimed, Destination, PREPARE_TTL, direct::Handshake};
use capsid_cluster_protocol::{ATTACHMENT_PROTOCOL, Claim};
use capsid_cluster_registry::Moment;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::net::{self, read_frame};
use capsid_identity::PeerDigest;
use capsid_model::cluster::WorkerSession;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{io, time};

use crate::{
    dispatch::AttachmentCheck,
    transport::{
        Connection,
        routes::{CHECK_INTERVAL, Received, Reply, UPGRADE_TIMEOUT},
    },
};

pub(crate) async fn serve(received: Received<'_>) -> Result<Reply> {
    let connection = received.connection.clone();
    let (peer, claim, upgrade) = received.admit_upgrade::<Claim>(ATTACHMENT_PROTOCOL).await?;
    let session = claim.session;
    let claimed = self::claim(&connection, peer.clone(), claim).await?;
    let tasks = connection.attachments.tasks.clone();
    let attachment = Attachment {
        connection,
        peer,
        session,
    };
    tasks.spawn(attachment.run(claimed, upgrade));
    Ok(net::switching_protocols(ATTACHMENT_PROTOCOL))
}

pub(crate) async fn claim(
    connection: &Connection,
    peer: PeerDigest,
    claim: Claim,
) -> Result<Claimed> {
    let (broker, epoch) = (Arc::clone(&connection.attachments), connection.epoch);
    connection
        .registry(move |registry| {
            registry.with_execution(&peer, claim.session, epoch, Moment::now()?, |_| {
                broker.claim(claim)
            })
        })
        .await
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
        let Ok(Ok(upgraded)) = time::timeout(UPGRADE_TIMEOUT, upgrade).await else {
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
                    "remote attachment {target}: preparation report: {}",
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

        let (channel, mut relay) = io::duplex(net::RELAY_BUFFER_BYTES);
        if response.send(Ok(channel)).is_err() {
            return;
        }

        let result = tokio::select! {
            () = cancel.cancelled() => Ok(()),
            result = self.monitor(&target, access) => result,
            result = net::copy(&mut wire, &mut relay) => result.map(drop).map_err(Error::from),
        };
        if let Err(error) = result {
            cancel.cancel();
            diagnostic::error!("remote attachment {target}: {}", error.report());
        }
    }

    async fn monitor(&self, target: &Destination, access: Access) -> Result<()> {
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
            time::sleep(CHECK_INTERVAL).await;
        }
    }
}
