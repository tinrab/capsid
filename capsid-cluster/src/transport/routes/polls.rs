use std::{sync::Arc, time::Duration};

use capsid_attachment::{AttachmentPoll, OFFER_INTERVAL, Ticket};
use capsid_cluster_protocol::{HOLD_TIMEOUT, Route};
use capsid_cluster_registry::Moment;
use capsid_error::{Error, Result};
use capsid_identity::PeerDigest;
use hyper::{body::Incoming, http::Request};
use tokio::{sync::watch, time};

use crate::{
    dispatch::{Polled, WorkerPoll},
    transport::{
        Connection,
        routes::{body, parse, submit},
    },
};

// Routes are compiled again at most this often while a worker waits.
const ROUTE_SETTLE: Duration = Duration::from_millis(200);

async fn lost(mut leading: watch::Receiver<bool>) {
    let _ = leading.wait_for(|leading| !leading).await;
}

// Answers a worker's poll as soon as there is something in it, and otherwise
// when the hold ends.
pub(crate) async fn execution(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Polled> {
    let peer = connection.admit(Route::Execution, peer).await?;
    let poll: WorkerPoll = parse(
        &body(request, Route::Execution).await?,
        "invalid execution poll",
    )?;
    let commits = &connection.owner()?.commits;
    let (mut work, mut routes) = (commits.worker(poll.session.node), commits.routes());
    let lost = lost(connection.lead.leadership.changes());
    let hold = time::sleep(HOLD_TIMEOUT);
    tokio::pin!(hold, lost);
    loop {
        work.mark_unchanged();
        routes.mark_unchanged();
        let held = submit(connection, peer.clone(), poll.clone()).await?;
        if !held.polled.is_empty() {
            return Ok(held.polled);
        }

        tokio::select! {
            () = &mut hold => return Ok(held.polled),
            () = &mut lost => {
                return Err(Error::not_leader(connection.lead.leadership.leader_address()));
            }
            _ = work.changed() => {}
            _ = routes.changed(), if held.routed => time::sleep(ROUTE_SETTLE).await,
        }
    }
}

// Answers with the attachments that clients opened to a worker, in the same way.
pub(crate) async fn attachments(
    request: Request<Incoming>,
    peer: Option<PeerDigest>,
    connection: &Connection,
) -> Result<Vec<Ticket>> {
    let peer = connection.admit(Route::Attachments, peer).await?;
    let AttachmentPoll { session } = parse(
        &body(request, Route::Attachments).await?,
        "invalid attachment poll",
    )?;
    let mut opened = connection.attachments.opened(session.node);
    let lost = lost(connection.lead.leadership.changes());
    let hold = time::sleep(HOLD_TIMEOUT);
    tokio::pin!(hold, lost);
    loop {
        opened.mark_unchanged();
        let (peer, broker, epoch) = (
            peer.clone(),
            Arc::clone(&connection.attachments),
            connection.epoch,
        );
        let tickets = connection
            .registry(move |registry| {
                registry.with_execution(&peer, session, epoch, Moment::now()?, |report| {
                    broker.poll(session, report)
                })
            })
            .await?;
        if !tickets.is_empty() {
            return Ok(tickets);
        }

        tokio::select! {
            () = &mut hold => return Ok(tickets),
            () = &mut lost => {
                return Err(Error::not_leader(connection.lead.leadership.leader_address()));
            }
            _ = opened.changed() => {}
            // An unclaimed ticket is offered again.
            () = time::sleep(OFFER_INTERVAL) => {}
        }
    }
}
