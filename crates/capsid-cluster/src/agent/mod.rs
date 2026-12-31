mod host;
pub mod leaving;
mod peer_ingress;

use std::{
    fs,
    num::NonZeroU64,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_attempt::lease::Leases;
use capsid_cluster_protocol::sessions::{Ack, Connect, Connected, Disconnect, Heartbeat};
use capsid_core::{ErrorReport, diagnostic, millis};
use capsid_durable_storage::Shards;
use capsid_edge::{Edge, Listen};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{Streams, gateway as guest, labels::NodeLabels, leader::Leader};
use capsid_host::{ProcessOnBoot, ServiceTask, StateRoot, userfault};
use capsid_identity::{
    Connectivity, ControlTransport, Identity, Membership, PeerDigest, private_read,
};
use capsid_ledger_storage::Ledgers;
use capsid_membership::{
    self as membership, MemberLink, Renewer, fatal, load_membership,
    p2p::{Network, PeerTraffic},
    peers, renew_locked,
};
use capsid_model::{
    AgentTag, ClusterId, NodeId, RuntimeMode,
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
    versions,
};
use capsid_network::protection;
use capsid_placement::node::{Capability, Ingress, Report};
use capsid_protocol::reason;
use capsid_recovery as recovery;
use capsid_runtime::Drivers;
use capsid_worker::{Host, HostBudget, Worker, WorkerConfig, prepare_images};
use capsid_worker_journal::WorkerJournal;
use capsid_workspace_host::{GatewayService, gateway as workspace};
pub use host::HostWorker;
use peer_ingress::PeerIngress;
use serde::{Deserialize, Serialize};
use tokio::{runtime::Handle, sync::watch, time};
use tokio_util::sync::CancellationToken;

use crate::{
    attachments::worker::{Attachments, Handles},
    blobs::{BlobHolders, Keeper},
    delivery::{self, Delivery, TransferOptions},
    durables::ShardOwners,
    edge::{Replicas, Shares, addresses::Announcer},
    enrolled::Enrolled,
    ingress_server,
    keys::{LeaderKeys, LeaderLedgerKeys},
    leader::LinkedLeader,
    ledgers::{SegmentPeers, SequencerPeers},
    log_export,
    private_calls::CallCounter,
    private_services,
    replicas::{self, ReplicaPeers},
    workspaces,
};

const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(2);

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Starting,

    Connected {
        controller_epoch: NonZeroU64,

        sequence: NonZeroU64,
    },

    Disconnected {
        reason: String,
    },

    Unavailable {
        reason: String,
    },

    Stopped,
}

impl State {
    fn kind(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Connected { .. } => "connected",
            Self::Disconnected { .. } => "disconnected",
            Self::Unavailable { .. } => "unavailable",
            Self::Stopped => "stopped",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub agent: AgentTag,

    pub process: ProcessOnBoot,

    pub state: State,

    pub certificate_sha256: PeerDigest,

    pub certificate_expires_at: UnixMillis,

    pub renewal_error: Option<String>,

    #[serde(default)]
    pub execution_error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AgentStatus {
    pub record: Record,

    pub process_live: bool,

    pub connectivity: Connectivity,
}

impl AgentStatus {
    // Whether the worker runs, and its last heartbeat reached a controller.
    pub fn is_connected(&self) -> bool {
        self.process_live && matches!(self.record.state, State::Connected { .. })
    }
}

pub fn status(root: &StateRoot) -> Result<AgentStatus> {
    let record: Record = private_read(&root.agent_status())?;
    let process_live = record.process.is_live(&capsid_host::boot_id()?)?;
    let connectivity = Connectivity::load(root)?;
    Ok(AgentStatus {
        record,
        process_live,
        connectivity,
    })
}

// The worker's controller session: its renewed membership and its heartbeats.
struct ClientState {
    renewer: Renewer,

    heartbeats: Heartbeats,
}

impl ClientState {
    fn open(root: &StateRoot, link: MemberLink) -> Result<Self> {
        Ok(Self {
            renewer: Renewer::load(root, Role::Worker)?,
            heartbeats: Heartbeats::open(root, link)?,
        })
    }

    async fn tick(&mut self, report: Report) -> Result<Ack> {
        let membership = self.renewer.renew().await?;
        let ack = self.heartbeats.tick(membership, report).await?;
        if let Err(error) = self.renewer.save_controllers(&ack.controllers) {
            diagnostic::error!("worker controller list: {}", error.report());
        }
        Ok(ack)
    }

    async fn disconnect(&mut self) {
        self.heartbeats.disconnect(self.renewer.membership()).await;
    }
}

struct Heartbeats {
    root: StateRoot,

    link: MemberLink,

    journal: WorkerJournal,

    tag: AgentTag,

    last_epoch: u64,

    session: Option<WorkerSession>,

    sequence: u64,

    pending: Option<Heartbeat>,
}

impl Heartbeats {
    fn open(root: &StateRoot, link: MemberLink) -> Result<Self> {
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_agent()?;
        Ok(Self {
            root: root.to_owned(),
            link,
            journal,
            tag: started.tag,
            last_epoch: started.controller_epoch,
            session: None,
            sequence: 0,
            pending: None,
        })
    }

    async fn tick(&mut self, membership: &Membership, report: Report) -> Result<Ack> {
        let session = self.connect(membership, &report).await?;
        if self.pending.is_none() {
            let sequence = self
                .sequence
                .checked_add(1)
                .filter(|v| i64::try_from(*v).is_ok())
                .and_then(NonZeroU64::new)
                .ok_or_else(|| Error::internal("worker observation sequence exhausted"))?;
            self.pending = Some(Heartbeat {
                protocol: versions::CLUSTER_PROTOCOL,
                session,
                sequence,
                report,
            });
        }

        let pending = self
            .pending
            .as_ref()
            .ok_or_else(|| Error::internal("worker report was not prepared"))?;
        let ack: Ack = match self.link.call_as(membership, pending).await {
            Ok(ack) => ack,
            Err(error) => {
                self.session = None;
                return Err(error);
            }
        };
        if ack.protocol != versions::CLUSTER_PROTOCOL
            || ack.session != session
            || ack.sequence != pending.sequence
        {
            return Err(Error::invalid(
                "controller acknowledged a different worker observation",
            ));
        }

        self.sequence = ack.sequence.get();
        self.pending = None;
        Ok(ack)
    }

    async fn connect(&mut self, membership: &Membership, report: &Report) -> Result<WorkerSession> {
        if let Some(session) = self.session {
            return Ok(session);
        }

        let request = Connect {
            protocol: versions::CLUSTER_PROTOCOL,
            agent: self.tag,
            boot_id: report.boot_id,
            last_controller_epoch: self.last_epoch,
        };
        // A controller restored from a snapshot has the peer binding of an older
        // certificate.
        if membership.cluster.libp2p.is_some() {
            peers::bind_membership(&self.root, Role::Worker, membership).await?;
        }

        let connected: Connected = self.link.call_as(membership, &request).await?;
        if connected.protocol != versions::CLUSTER_PROTOCOL
            || connected.session.node != report.id
            || connected.session.agent != self.tag
        {
            return Err(Error::invalid(
                "controller returned a different worker session",
            ));
        }

        if connected.session.controller_epoch.get() < self.last_epoch {
            return Err(Error::conflict(
                "controller incarnation moved backwards; restore accepted controller history",
            ));
        }

        self.journal
            .accept_controller_epoch(connected.session.controller_epoch)?;
        if connected.session.controller_epoch.get() != self.last_epoch {
            self.sequence = 0;
            self.pending = None;
        }

        self.last_epoch = connected.session.controller_epoch.get();
        self.session = Some(connected.session);
        Ok(connected.session)
    }

    async fn disconnect(&mut self, membership: &Membership) {
        let Some(session) = self.session.take() else {
            return;
        };
        let Some(sequence) = self
            .pending
            .as_ref()
            .map_or(self.sequence, |v| v.sequence.get())
            .checked_add(1)
            .and_then(NonZeroU64::new)
        else {
            return;
        };
        let request = Disconnect {
            protocol: versions::CLUSTER_PROTOCOL,
            session,
            sequence,
        };
        let _ = time::timeout(DISCONNECT_TIMEOUT, self.link.call_as(membership, &request)).await;
    }
}

fn check_kvm() -> Result<()> {
    let unavailable = |error| Error::unsupported("KVM is unavailable").with_source(error);
    let kvm = kvm_ioctls::Kvm::new().map_err(unavailable)?;
    kvm.create_vm().map_err(unavailable)?;
    Ok(())
}

// Drops Firecracker on a host without KVM, which may have other runtimes.
fn offered(drivers: &mut Drivers) -> Result<()> {
    if drivers.firecracker.is_some()
        && let Err(error) = check_kvm()
    {
        drivers.firecracker = None;
        if drivers.runtimes().is_empty() {
            return Err(error);
        }

        diagnostic::warning!("this worker does not offer firecracker: {}", error.report());
    }
    Ok(())
}

// How other hosts reach the worker's ingress.
#[derive(Debug, Clone, Copy)]
enum Reach {
    Configured(Connectivity),

    // Through the controller beside it, once the cluster is open over TCP.
    Controller,
}

impl Reach {
    fn ingress(self) -> bool {
        match self {
            Self::Configured(connectivity) => connectivity.ingress(),
            Self::Controller => true,
        }
    }

    fn report(self, root: &StateRoot, peer: Option<&PeerIngress>) -> Result<Option<Ingress>> {
        let version = versions::CLUSTER_PROTOCOL;
        let direct = |endpoint: Endpoint| Ingress::Direct {
            version,
            endpoint: endpoint.into(),
        };
        match self {
            Self::Configured(Connectivity::ControlOnly) => Ok(None),
            Self::Configured(Connectivity::Direct(endpoint)) => Ok(Some(direct(endpoint))),
            Self::Configured(Connectivity::Libp2p) => {
                let peer = peer.ok_or_else(|| Error::internal("worker peer task missing"))?;
                Ok(Some(peer.ingress()?))
            }
            Self::Controller => {
                let identity = Identity::load(root)?;
                Ok(Some(match identity.endpoint {
                    Some(endpoint) if identity.info.control_transport == ControlTransport::Tcp => {
                        direct(endpoint)
                    }
                    _ => Ingress::Local { version },
                }))
            }
        }
    }
}

pub async fn serve(mut host: Host, edge: Option<Listen>, connectivity: Connectivity) -> Result<()> {
    host.network.validate()?;
    let _lock = membership::lock_node(&host.root)?;
    host.root = StateRoot::new(fs::canonicalize(&host.root)?);
    let root = host.root.clone();
    recovery::check(&root)?;
    capsid_host::atomic_json(&root.worker_connectivity(), &connectivity)?;
    protection::publish(
        &root,
        host.network.protected_addresses.iter().copied(),
        Some(host.network.dns_upstream),
    )?;
    let traffic = if matches!(connectivity, Connectivity::Libp2p) {
        PeerTraffic::Data
    } else {
        PeerTraffic::Control
    };
    let network = membership::start_peer(&root, Role::Worker, traffic).await?;
    if traffic == PeerTraffic::Data && network.is_none() {
        return Err(Error::invalid(
            "libp2p ingress requires an enrolled peer runtime",
        ));
    }

    if connectivity.ingress() && !ingress_server::server_capable(&root)? {
        renew_locked(&root, Role::Worker).await?;
    }

    let reach = Reach::Configured(connectivity);
    let link = MemberLink::new(root.clone(), Role::Worker);
    let mut agent = Agent::start(&root, link.clone(), reach)?;
    let started = match offered(&mut host.drivers) {
        Ok(()) => Services::start(host, link, reach, network, None, edge.as_ref()).await,
        Err(error) => Err(error),
    };
    let services = match started {
        Ok(services) => services,
        Err(error) => {
            agent.record.state = State::Unavailable {
                reason: reason::of(&error),
            };
            agent.save()?;
            return Err(error);
        }
    };
    let result = run_until_shutdown(&mut agent, &services).await;
    services.shutdown().await.and(result)
}

async fn run_until_shutdown(agent: &mut Agent, services: &Services) -> Result<()> {
    let mut shutdown = capsid_host::Shutdown::listen()?;
    let stop = CancellationToken::new();
    let running = agent.run(services, &stop);
    tokio::pin!(running);
    tokio::select! {
        result = &mut running => return result,
        () = shutdown.requested() => stop.cancel(),
    }
    running.await
}

struct Agent {
    root: StateRoot,

    reach: Reach,

    client: ClientState,

    record: Record,
}

impl Agent {
    fn start(root: &StateRoot, link: MemberLink, reach: Reach) -> Result<Self> {
        let client = ClientState::open(root, link)?;
        let membership = client.renewer.membership();
        let record = Record {
            cluster: membership.cluster.id,
            node: membership.node(),
            agent: client.heartbeats.tag,
            process: ProcessOnBoot::current()?,
            state: State::Starting,
            certificate_sha256: membership.certificate.member.certificate_sha256.clone(),
            certificate_expires_at: membership.certificate.member.expires_at,
            renewal_error: None,
            execution_error: None,
        };
        let agent = Self {
            root: root.to_owned(),
            reach,
            client,
            record,
        };
        agent.save()?;
        Ok(agent)
    }

    fn save(&self) -> Result<()> {
        Ok(capsid_host::atomic_json(
            &self.root.agent_status(),
            &self.record,
        )?)
    }

    async fn run(&mut self, services: &Services, stop: &CancellationToken) -> Result<()> {
        let mut previous = self.record.state.kind();
        loop {
            let report = self.report(services)?;
            // The controller heard from the worker no earlier than this, so
            // the leases on its durable shards and its sandboxes count from here.
            let (sent, sent_since_boot) = (Instant::now(), capsid_host::boot_time()?);
            let result = tokio::select! {
                () = stop.cancelled() => break,
                result = self.client.tick(report) => result,
            };
            if let Ok(ack) = &result {
                services.shards.contacted(sent);
                if !ack.leases.is_empty() {
                    Leases::new(&sent_since_boot, ack.leases.clone()).save(&self.root)?;
                }

                if let Some(ending) = &ack.ending {
                    leaving::answered(&self.root, &sent_since_boot, ending)?;
                }
            }

            services.update(result.as_ref().ok());
            self.observe(result)?;
            if self.record.state.kind() != previous {
                previous = self.record.state.kind();
                let node = self.record.node;
                match self.record.state {
                    State::Disconnected { .. } | State::Unavailable { .. } => {
                        diagnostic::warning!("worker {node}: {previous}");
                    }
                    _ => diagnostic::info!("worker {node}: {previous}"),
                }
            }

            self.record.renewal_error = self.client.renewer.error().map(str::to_owned);
            self.record.execution_error = services.execution_error();
            self.save()?;
            tokio::select! {
                () = stop.cancelled() => break,
                () = time::sleep(HEARTBEAT_INTERVAL) => {}
            }
        }

        self.client.disconnect().await;
        self.record.state = State::Stopped;
        self.save()
    }

    fn report(&self, services: &Services) -> Result<Report> {
        services.check()?;
        let mut report = services.worker.inspect()?;
        report.ingress = self.reach.report(&self.root, services.peer.as_ref())?;
        if report
            .ingress
            .is_some_and(|ingress| ingress.destination().is_some())
        {
            report.capabilities.insert(Capability::DirectAttachments);
        }

        report.leaving_ms = leaving::left(&self.root)?.map(millis);
        report.edge = services.edge.as_ref().map(Edge::entrance);
        report.edge_tls = services.edge.as_ref().and_then(Edge::tls);
        report.edge_addresses = services.announcer.as_ref().map(Announcer::report);

        report.execution_error = report
            .execution_error
            .or_else(|| services.execution_error());
        Ok(report)
    }

    fn observe(&mut self, result: Result<Ack>) -> Result<()> {
        self.record.state = match result {
            Ok(ack) => State::Connected {
                controller_epoch: ack.session.controller_epoch,
                sequence: ack.sequence,
            },
            Err(error) if fatal(&error) => {
                self.record.state = State::Unavailable {
                    reason: reason::of(&error),
                };
                self.save()?;
                return Err(error);
            }
            Err(error) => State::Disconnected {
                reason: reason::of(&error),
            },
        };
        let certificate = &self.client.renewer.membership().certificate.member;
        self.record.certificate_sha256 = certificate.certificate_sha256.clone();
        self.record.certificate_expires_at = certificate.expires_at;
        Ok(())
    }
}

// The worker's long-running services, each following the current controller session.
struct Services {
    edge: Option<Edge>,

    announcer: Option<Announcer>,

    logs: ServiceTask<Error>,

    blobs: ServiceTask<Error>,

    // For the gateways, the edge, and the log export, which ask the leader on
    // their own.
    session: watch::Sender<Option<WorkerSession>>,

    link: MemberLink,

    worker: Enrolled,

    egress: capsid_egress_authority::Authority,

    workspace_gateway: GatewayService,

    guest_gateway: GatewayService,

    shards: Shards,

    claims: ServiceTask<Error>,

    delivery: Delivery,

    attachments: Attachments,

    private: Option<private_services::Gateway>,

    ingress: Option<ServiceTask<Error>>,

    peer: Option<PeerIngress>,
}

impl Services {
    async fn start(
        mut host: Host,
        link: MemberLink,
        reach: Reach,
        network: Option<Network>,
        budget: Option<HostBudget>,
        edge: Option<&Listen>,
    ) -> Result<Self> {
        prepare_images(&mut host)?;
        let builders = host.images.builders;
        let (root, mode) = (host.root.clone(), host.mode);
        if let Some(units) = &host.drivers.systemd
            && let Err(error) = leaving::prepare(&root, units, host.shutdown_timeout)
        {
            diagnostic::warning!(
                "sandboxes here won't fall asleep before the host goes down: {}",
                error.report()
            );
        }

        let egress = capsid_egress_authority::Authority::start(root.clone(), link.clone())?;
        let session = watch::Sender::new(None);
        let workspace_gateway = workspace::start(
            root.clone(),
            mode,
            workspaces::connector(root.clone(), link.clone(), session.subscribe()),
        );
        let leader: Arc<dyn Leader> = Arc::new(LinkedLeader::new(
            root.clone(),
            link.clone(),
            session.subscribe(),
        ));
        let streams = Streams::default();
        let shards = Shards::new(root.clone(), Arc::new(ReplicaPeers::new(root.clone())));
        let ledgers = Ledgers::open(
            root.clone(),
            Arc::new(SegmentPeers::new(root.clone())),
            Arc::new(SequencerPeers::new(root.clone())),
            Arc::new(LeaderLedgerKeys::new(link.clone(), session.subscribe())),
        )?;
        // A worker that has routes is enrolled; one beside a controller
        // enrolls after its services start.
        let table = private_services::RouteTable::load(&root)?;
        let calls = CallCounter::default();
        let labels = NodeLabels::default();
        if let Some(table) = &table {
            calls.faults().replace(table.routes.faults.clone());
            labels.replace(table.routes.labels.clone());
            let node = load_membership(&root, Role::Worker)?.node();
            shards.route(node, &table.routes, &table.seats)?;
            ledgers.route(node, &table.routes)?;
        }

        let holders = BlobHolders::new(root.clone());
        let guest_gateway = guest::start(
            root.clone(),
            mode,
            Arc::clone(&leader),
            streams.clone(),
            shards.clone(),
            guest::Shared {
                owners: Arc::new(ShardOwners::new(
                    root.clone(),
                    shards.clone(),
                    calls.clone(),
                )),
                ledgers: ledgers.clone(),
                holders: Arc::new(holders.clone()),
                faults: calls.faults().clone(),
                labels: labels.clone(),
            },
        );
        let keys = LeaderKeys::new(leader, Handle::current());
        let worker = Worker::open(WorkerConfig {
            keys: Arc::new(keys),
            workspace_gateway: Some(workspace_gateway.handle()),
            guest_gateway: Some(guest_gateway.handle()),
            private_socket: reach.ingress().then(|| root.private_socket()),
            egress: Some(egress.source().clone()),
            budget,
            ..WorkerConfig::new(host)
        })?;

        // A restore may start before its checkpoint has arrived only where a
        // page server can serve the memory as it arrives.
        let restores_lazily = userfault::available(worker.mode == RuntimeMode::Jailed);
        let images = worker.images().clone();
        let sleepers = worker.sleepers().clone();
        if let Some(table) = table {
            images.expect(table.images);
            sleepers.replace(table.routes.sleepers);
        }

        let shortage = worker.watch_shortage();
        let worker = Enrolled::start(worker)?;
        let shares = Shares::open(root.clone())?;
        let delivery = Delivery::start(
            delivery::Handles {
                root: root.clone(),
                link: link.clone(),
                signals: worker.signals().clone(),
                calls: calls.clone(),
                labels,
                shares: shares.clone(),
                shards: shards.clone(),
                ledgers: ledgers.clone(),
                images,
                sleepers,
                shortage,
            },
            TransferOptions {
                beside_controller: matches!(reach, Reach::Controller),
                restores_lazily,
                images: builders.get(),
            },
        );
        let attachments = Attachments::start(
            root.clone(),
            link.clone(),
            worker.management(),
            Handles {
                streams,
                shards: shards.clone(),
                ledgers: ledgers.clone(),
            },
        );
        let private = reach
            .ingress()
            .then(|| private_services::Gateway::start(root.clone(), calls.clone()))
            .transpose()?;
        let serving = ingress_server::Serving {
            calls: calls.clone(),
            shares: shares.clone(),
            shards: shards.clone(),
            ledgers: ledgers.clone(),
            holders: holders.clone(),
        };
        let direct = || attachments.direct(worker.management());
        let ingress = match reach {
            Reach::Controller => Some(ingress_server::listen_local(
                root.clone(),
                direct(),
                serving.clone(),
            )?),
            Reach::Configured(Connectivity::Direct(endpoint)) => Some(
                ingress_server::listen(root.clone(), endpoint, direct(), serving.clone()).await?,
            ),
            Reach::Configured(_) => None,
        };
        let peer = network
            .map(|network| {
                let data = matches!(reach, Reach::Configured(Connectivity::Libp2p));
                PeerIngress::start(root.clone(), network, data.then(direct), serving)
            })
            .transpose()?;
        let logs = log_export::start(root.clone(), link.clone(), session.subscribe());
        let blobs = Keeper::new(holders, link.clone(), session.subscribe()).start();
        let mut announcer = None;
        let edge = match edge {
            Some(listen) => {
                let replicas =
                    Replicas::new(shares.clone(), calls, link.clone(), session.subscribe());
                let edge = Edge::start(listen, Arc::new(replicas)).await?;
                if listen.shared {
                    announcer = Some(Announcer::start(root.clone(), &shares, edge.shared())?);
                }
                Some(edge)
            }
            None => None,
        };
        Ok(Self {
            edge,
            announcer,
            logs,
            blobs,
            session,
            link,
            worker,
            egress,
            workspace_gateway,
            guest_gateway,
            claims: replicas::claims(shards.clone()),
            shards,
            delivery,
            attachments,
            private,
            ingress,
            peer,
        })
    }

    fn check(&self) -> Result<()> {
        if let Some(ingress) = &self.ingress {
            ingress.check()?;
        }

        if let Some(private) = &self.private {
            private.check()?;
        }

        if let Some(edge) = &self.edge {
            edge.check()?;
        }

        if let Some(announcer) = &self.announcer {
            announcer.check()?;
        }

        if let Some(peer) = &self.peer {
            peer.check()?;
        }

        self.delivery.check()?;
        self.attachments.check()?;
        self.workspace_gateway.check()?;
        self.guest_gateway.check()?;
        self.logs.check()?;
        self.blobs.check()?;
        self.claims.check()?;
        self.egress.check()
    }

    fn update(&self, ack: Option<&Ack>) {
        let session = ack.map(|ack| ack.session);
        self.delivery.update(session);
        self.attachments.update(session);
        self.egress.source().update(session);
        self.session.send_replace(session);
    }

    fn execution_error(&self) -> Option<String> {
        self.delivery.error()
    }

    async fn shutdown(self) -> Result<()> {
        // Before the edge closes its listener, so that clients go elsewhere.
        let announcer = stop(self.announcer, Announcer::shutdown).await;
        // Before the rest, so that its requests still find what they need.
        let edge = stop(self.edge, Edge::shutdown).await;
        let logs = self.logs.shutdown().await;
        let blobs = self.blobs.shutdown().await;
        let claims = self.claims.shutdown().await;
        let delivery = self.delivery.shutdown().await;
        self.workspace_gateway.shutdown().await;
        self.guest_gateway.shutdown().await;
        let attachments = self.attachments.shutdown().await;
        let ingress = stop(self.ingress, ServiceTask::shutdown).await;
        let private = stop(self.private, private_services::Gateway::shutdown).await;
        let peer = stop(self.peer, PeerIngress::shutdown).await;
        edge.and(announcer)
            .and(delivery)
            .and(attachments)
            .and(ingress)
            .and(self.egress.shutdown().await)
            .and(private)
            .and(peer)
            .and(logs)
            .and(blobs)
            .and(claims)
    }
}

async fn stop<T, F: Future<Output = Result<()>>>(
    service: Option<T>,
    shutdown: impl FnOnce(T) -> F,
) -> Result<()> {
    match service {
        Some(service) => shutdown(service).await,
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests;
