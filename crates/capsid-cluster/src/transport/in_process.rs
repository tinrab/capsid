use std::{
    collections::BTreeMap,
    convert::Infallible,
    num::{NonZeroU16, NonZeroU64},
    sync::{Arc, Mutex},
};

use capsid_attachment::{Claimed, Destination, Operation, Ticket};
use capsid_client::Attachment;
use capsid_cluster_protocol::{
    Claim,
    sessions::{Connect, Heartbeat},
};
use capsid_cluster_registry::Moment;
use capsid_core::{Category, ErrorReport as _, diagnostic, sync::lock};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    GuestCall, GuestReply,
    api::{ApiReply, ApiRequest, ApiSender},
    calls::InSession,
    leader::{Answering, Leader},
};
use capsid_host::{StateRoot, net, secret::SealingKey};
use capsid_identity::{PeerDigest, SigningRequest};
use capsid_ledger_storage::{Asking, FollowedLedgers, LedgerAuthority, Ledgers};
use capsid_model::{
    AttemptId, NodeId, ShardId,
    cluster::{Role, WorkerSession},
    private_network::{Network, Routes},
    time::UnixMillis,
    versions,
};
use capsid_placement::node::Report;
use capsid_protocol::ContentDigest;
use capsid_worker_journal::WorkerJournal;
use tokio::{io, net::UnixStream};

use crate::{
    attachments::worker::serve_ledger,
    delivery::{accept_commands, acknowledge, batch},
    dispatch::{Changes, WorkerPoll, WorkerReport, networks_digest},
    ledgers::{FloorRequest, KeyRequest, ShardsRequest},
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

// Opens a port of a sandbox that the worker runs.
pub trait OpenPort: Send + Sync {
    fn open(&self, attempt: AttemptId, port: NonZeroU16) -> Answering<'_, UnixStream>;
}

// What the leader and the worker have of each other.
#[derive(Default)]
struct Sent {
    heartbeats: u64,

    networks: Option<ContentDigest>,

    routes: Option<ContentDigest>,

    edge: Option<ContentDigest>,

    // What the leader heard of the worker's volumes.
    volumes: Option<ContentDigest>,
}

// What changed for a worker, beside the commands in its journal.
#[derive(Default)]
pub struct News {
    pub networks: Option<Vec<Network>>,

    pub routes: Option<Routes>,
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

    // Waits for news from the leader, of which commands and volumes go into the
    // journal, and the shards of ledgers into `followed`.
    pub async fn receive(
        &self,
        journal: &mut WorkerJournal,
        followed: &FollowedLedgers,
    ) -> Result<News> {
        let request = {
            let sent = lock(&self.sent);
            WorkerPoll {
                session: self.session,
                receipt: journal.get_execution_receipt()?,
                inventory: None,
                volumes: journal.volume_report()?.digest,
                private_networks: sent.networks.clone(),
                withdrawn_gpus: BTreeMap::new(),
                private_routes: sent.routes.clone(),
                edge: sent.edge.clone(),
                ledgers: followed.versions(),
            }
        };
        let polled = polls::execution(&self.connection, self.peer.clone(), request).await?;
        if let Some(snapshot) = &polled.volumes {
            journal.accept_volumes(polled.session, snapshot)?;
        }

        accept_commands(journal, &polled)?;
        if let Some(newest) = &polled.ledgers {
            let fetch = |ledger, after| {
                let request = ShardsRequest {
                    session: self.session,
                    ledger,
                    after,
                };
                submit(&self.connection, self.peer.clone(), request)
            };
            followed.follow(newest, fetch).await?;
        }

        let mut sent = lock(&self.sent);
        if let Some(share) = &polled.edge {
            sent.edge = Some(share.digest()?);
        }

        if let Some(networks) = &polled.private_networks {
            sent.networks = Some(networks_digest(networks)?);
        }

        if let Some(table) = &polled.private_routes {
            sent.routes = Some(table.digest()?);
        }

        Ok(News {
            networks: polled.private_networks,
            routes: polled.private_routes.map(|table| table.routes),
        })
    }

    // Tells the leader what the journal observed since the last report, and
    // `changes`.
    pub async fn report(&self, journal: &mut WorkerJournal, mut changes: Changes) -> Result<()> {
        let observations = batch(journal.list_execution_observations()?)?;
        changes.observations.clone_from(&observations);
        let facts = journal.volume_report()?;
        let digest = ContentDigest::of(&serde_json::to_vec(&facts)?);
        let volumes = facts.digest.is_some() && lock(&self.sent).volumes.as_ref() != Some(&digest);
        changes.volumes = volumes.then_some(facts);
        if changes == Changes::default() {
            return Ok(());
        }

        let request = WorkerReport {
            session: self.session,
            receipt: journal.get_execution_receipt()?,
            changes,
        };
        let reported = submit(&self.connection, self.peer.clone(), request).await?;
        if volumes {
            lock(&self.sent).volumes = Some(digest);
        }

        acknowledge(journal, &observations, &reported)
    }

    // Serves the calls of operators to the ledgers that this worker sequences,
    // and to the ports of its sandboxes, which `ports` opens.
    pub async fn serve_attachments(
        &self,
        ledgers: &Ledgers,
        ports: Arc<dyn OpenPort>,
    ) -> Result<Infallible> {
        loop {
            let tickets =
                polls::attachments(&self.connection, self.peer.clone(), self.session).await?;
            for ticket in tickets {
                let claim = Claim {
                    session: self.session,
                    ticket: ticket.id,
                };
                let claimed =
                    match attachments::claim(&self.connection, self.peer.clone(), claim).await {
                        Ok(claimed) => claimed,
                        // Whoever wanted the attachment has left.
                        Err(error) if error.category() == Category::PermissionDenied => continue,
                        Err(error) => return Err(error),
                    };
                let ports = Arc::<dyn OpenPort>::clone(&ports);
                tokio::spawn(serve(ledgers.clone(), ports, ticket, claimed));
            }
        }
    }
}

async fn serve(ledgers: Ledgers, ports: Arc<dyn OpenPort>, ticket: Ticket, claimed: Claimed) {
    let Claimed {
        response, cancel, ..
    } = claimed;
    let (channel, mut served) = io::duplex(net::RELAY_BUFFER_BYTES);
    match (ticket.target, ticket.operation) {
        (Destination::Worker { project, node }, Operation::Ledger { shard }) => {
            if response.send(Ok(channel)).is_err() {
                return;
            }

            tokio::select! {
                () = cancel.cancelled() => {}
                result = serve_ledger(&ledgers, project, node, shard, &mut served) => {
                    if let Err(error) = result {
                        diagnostic::error!("operator's call to ledger shard {shard}: {}", error.report());
                    }
                }
            }
        }
        (Destination::Attempt(target), Operation::Tcp { port }) => {
            let mut socket = match ports.open(target.attempt, port).await {
                Ok(socket) => socket,
                Err(error) => {
                    let _ = response.send(Err(error));
                    return;
                }
            };
            if response.send(Ok(channel)).is_err() {
                return;
            }

            tokio::select! {
                () = cancel.cancelled() => {}
                // Either side may leave at any time.
                _ = net::relay_framed(&mut served, &mut socket) => {}
            }
        }
        _ => {
            let _ = response.send(Err(Error::unsupported(
                "a simulated worker serves no attachments but those to ports and ledgers",
            )));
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

impl LedgerAuthority for InProcess {
    fn key(&self, shard: ShardId) -> Asking<'_, SealingKey> {
        Box::pin(async move {
            let request = KeyRequest {
                session: self.session,
                shard,
            };
            let key = submit(&self.connection, self.peer.clone(), request).await?;
            Ok(SealingKey::from_bytes(&key)?)
        })
    }

    fn floor(&self, shard: ShardId) -> Asking<'_, Option<u64>> {
        let request = FloorRequest {
            session: self.session,
            shard,
        };
        Box::pin(submit(&self.connection, self.peer.clone(), request))
    }
}
