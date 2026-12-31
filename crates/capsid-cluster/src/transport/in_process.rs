use std::{collections::BTreeMap, convert::Infallible, num::NonZeroU64, sync::Mutex};

use capsid_attachment::{Claimed, Destination, Operation, Ticket};
use capsid_client::Attachment;
use capsid_cluster_protocol::{
    Claim,
    sessions::{Connect, Heartbeat},
};
use capsid_cluster_registry::Moment;
use capsid_core::{ErrorReport as _, diagnostic, sync::lock};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestReply,
    api::{ApiReply, ApiRequest, ApiSender},
    calls::InSession,
    leader::{Answering, Leader},
};
use capsid_host::{StateRoot, net, secret::SealingKey};
use capsid_identity::{PeerDigest, SigningRequest};
use capsid_ledger_storage::{Asking, LedgerKeys, Ledgers};
use capsid_model::{
    LedgerId, NodeId,
    cluster::{Role, WorkerSession},
    private_network::Routes,
    time::UnixMillis,
    versions,
};
use capsid_placement::node::Report;
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use tokio::io;

use crate::{
    attachments::worker::serve_ledger,
    delivery::{accept_commands, acknowledge, batch},
    dispatch::{Changes, WorkerPoll, WorkerReport},
    keys::LedgerKeyRequest,
    transport::{
        Connection,
        routes::{self, attachments, polls, project_api, submit},
    },
};

// A worker in the leader's own process, such as one of the simulator. The
// leader knows it as it knows every member, and only the connection is missing.
pub struct InProcess {
    connection: Connection,

    peer: PeerDigest,

    session: WorkerSession,

    sent: Mutex<Sent>,
}

// What the leader and the worker have of each other.
#[derive(Default)]
struct Sent {
    heartbeats: u64,

    routes: Option<ContentDigest>,

    edge: Option<ContentDigest>,
}

// Enrolls the worker whose journal is in `root`, and starts its session.
pub(crate) async fn join(connection: &Connection, root: &StateRoot) -> Result<InProcess> {
    let connection = connection.current();
    let info = &connection.identity.info;
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    let node = journal.node_id()?;
    let digest = ContentDigest::of(info.ca_certificate.as_bytes());
    journal.join_cluster(info.id, &digest, Role::Worker)?;
    let agent = journal.begin_agent()?;
    let request = Connect {
        protocol: versions::CLUSTER_PROTOCOL,
        agent: agent.tag,
        boot_id: capsid_host::boot_id()?,
        last_controller_epoch: agent.controller_epoch,
    };
    let (key, epoch) = (SigningRequest::generate()?, connection.epoch);
    let (peer, session) = connection
        .registry(move |registry| {
            let member = registry
                .enroll_host(node, &key.csr, UnixMillis::now())?
                .member;
            let peer = member.certificate_sha256;
            let connected = registry.connect(&peer, &request, epoch, Moment::now()?)?;
            Ok((peer, connected.session))
        })
        .await?;
    journal.accept_controller_epoch(session.controller_epoch)?;
    Ok(InProcess {
        connection,
        peer,
        session,
        sent: Mutex::default(),
    })
}

impl InProcess {
    pub fn node(&self) -> NodeId {
        self.session.node
    }

    fn in_session<T>(&self, asked: T) -> InSession<T> {
        InSession {
            session: self.session,
            asked,
        }
    }

    pub async fn heartbeat(&self, report: Report) -> Result<()> {
        let sequence = {
            let mut sent = lock(&self.sent);
            sent.heartbeats += 1;
            NonZeroU64::new(sent.heartbeats).unwrap_or(NonZeroU64::MIN)
        };
        let request = Heartbeat {
            protocol: versions::CLUSTER_PROTOCOL,
            session: self.session,
            sequence,
            report,
        };
        routes::heartbeat(&self.connection, self.peer.clone(), request).await?;
        Ok(())
    }

    // Waits for news from the leader. Commands go into the journal, and routes
    // that changed are returned.
    pub async fn receive(&self, journal: &mut WorkerJournal) -> Result<Option<Routes>> {
        let request = {
            let sent = lock(&self.sent);
            WorkerPoll {
                session: self.session,
                receipt: journal.get_execution_receipt()?,
                inventory: None,
                volumes: None,
                private_networks: None,
                withdrawn_gpus: BTreeMap::new(),
                private_routes: sent.routes.clone(),
                edge: sent.edge.clone(),
            }
        };
        let polled = polls::execution(&self.connection, self.peer.clone(), request).await?;
        accept_commands(journal, &polled)?;
        let mut sent = lock(&self.sent);
        if let Some(share) = &polled.edge {
            sent.edge = Some(share.digest()?);
        }

        let Some(table) = polled.private_routes else {
            return Ok(None);
        };
        sent.routes = Some(table.digest()?);
        Ok(Some(table.routes))
    }

    // Tells the leader what the journal observed since the last report, and
    // `changes`.
    pub async fn report(&self, journal: &mut WorkerJournal, mut changes: Changes) -> Result<()> {
        let observations = batch(journal.list_execution_observations()?)?;
        changes.observations.clone_from(&observations);
        if changes == Changes::default() {
            return Ok(());
        }

        let request = WorkerReport {
            session: self.session,
            receipt: journal.get_execution_receipt()?,
            changes,
        };
        let reported = submit(&self.connection, self.peer.clone(), request).await?;
        acknowledge(journal, &observations, &reported)
    }

    // Serves the calls of operators to the ledgers that this worker sequences.
    pub async fn serve_operators(&self, ledgers: &Ledgers) -> Result<Infallible> {
        loop {
            let tickets =
                polls::attachments(&self.connection, self.peer.clone(), self.session).await?;
            for ticket in tickets {
                let claim = Claim {
                    session: self.session,
                    ticket: ticket.id,
                };
                let claimed =
                    attachments::claim(&self.connection, self.peer.clone(), claim).await?;
                tokio::spawn(serve(ledgers.clone(), ticket, claimed));
            }
        }
    }
}

async fn serve(ledgers: Ledgers, ticket: Ticket, claimed: Claimed) {
    let Claimed {
        response, cancel, ..
    } = claimed;
    let (Destination::Worker { project, node }, Operation::Ledger { ledger }) =
        (ticket.target, ticket.operation)
    else {
        let _ = response.send(Err(Error::unsupported(
            "a worker in the controller's process serves calls to ledgers alone",
        )));
        return;
    };
    let (channel, mut served) = io::duplex(net::RELAY_BUFFER_BYTES);
    if response.send(Ok(channel)).is_err() {
        return;
    }

    tokio::select! {
        () = cancel.cancelled() => {}
        result = serve_ledger(&ledgers, project, node, ledger, &mut served) => {
            if let Err(error) = result {
                diagnostic::error!("operator's call to ledger {ledger}: {}", error.report());
            }
        }
    }
}

impl Leader for InProcess {
    fn answer(&self, call: GuestCall) -> Answering<'_, GuestReply> {
        Box::pin(async move {
            routes::guest(&self.connection, self.peer.clone(), self.in_session(call)).await
        })
    }

    fn request(&self, request: ApiRequest) -> Answering<'_, ApiReply> {
        Box::pin(async move {
            let request = self.in_session(request);
            project_api::forward(&self.connection, self.peer.clone(), request).await
        })
    }

    fn connect(&self, sender: ApiSender) -> Answering<'_, Attachment> {
        Box::pin(async move {
            let sender = self.in_session(sender);
            let caller = project_api::caller(&self.connection, self.peer.clone(), sender).await?;
            let (client, served) = io::duplex(net::RELAY_BUFFER_BYTES);
            let api = self.connection.api()?;
            tokio::spawn(api.serve_guest(Box::new(served), caller));
            Ok(Box::new(client) as Attachment)
        })
    }
}

impl LedgerKeys for InProcess {
    fn key(&self, ledger: LedgerId) -> Asking<'_> {
        Box::pin(async move {
            let request = LedgerKeyRequest {
                session: self.session,
                ledger,
            };
            let key = submit(&self.connection, self.peer.clone(), request).await?;
            Ok(SealingKey::from_bytes(&key)?)
        })
    }
}
