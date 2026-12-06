use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_attempt::{network::NetworkOptions, private_network::GatewayKind};
use capsid_cluster_protocol::{
    Route,
    sessions::{Ack, Connect, Connected, Disconnect, Heartbeat},
};
use capsid_error::{Error, Result};
use capsid_guest_gateway as guest;
use capsid_host::{ServiceTask, StateLayout, diagnostic};
use capsid_identity::{Connectivity, Membership, PeerDigest, private_read};
use capsid_membership::{
    self as membership, Renewer,
    p2p::{Network, PeerTraffic},
    renew_locked,
};
use capsid_model::{
    AgentTag, Category, ClusterId, NodeId, ProcessIdentity, RuntimeMode,
    cluster::{Labels, Role, WorkerSession},
    time::{BootId, UnixMillis},
    versions,
};
use capsid_network::protection;
use capsid_placement::node::{Capability, Ingress, Report};
use capsid_protocol::{ErrorReport, reason};
use capsid_recovery as recovery;
use capsid_runtime::Drivers;
use capsid_worker::{Host, PrivateGateway, Worker, WorkerConfig};
use capsid_worker_journal::WorkerJournal;
use capsid_workspace_host as workspace;
use peer_ingress::PeerIngress;
use serde::{Deserialize, Serialize};

use crate::{
    attachments::worker::Attachments,
    delivery::{Assignment, Delivery},
    enrolled::{Authority, Enrolled},
    ingress_server, private_services, secret_environment, workspaces,
};

const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(2);

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub agent: AgentTag,

    pub host_boot_id: BootId,

    pub process: ProcessIdentity,

    pub state: State,

    pub certificate_sha256: PeerDigest,

    pub certificate_expires_at: UnixMillis,

    pub renewal_error: Option<String>,

    #[serde(default)]
    pub execution_error: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct AgentStatus {
    pub record: Record,

    pub process_live: bool,

    pub connectivity: Connectivity,
}

pub fn status(root: &Path) -> Result<AgentStatus> {
    let record: Record = private_read(&root.agent_status())?;
    let process_live = record.host_boot_id == capsid_host::boot_id()?
        && capsid_host::process_is_live(&record.process)?;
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
    fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            renewer: Renewer::load(root, Role::Worker)?,
            heartbeats: Heartbeats::open(root)?,
        })
    }

    async fn tick(&mut self, report: Report) -> Result<Ack> {
        let membership = self.renewer.renew().await?;
        let ack = self.heartbeats.tick(membership, report).await?;
        if !ack.controllers.is_empty()
            && let Err(error) = self.renewer.save_controllers(&ack.controllers)
        {
            diagnostic::error!("worker controller list: {}", error.report());
        }
        Ok(ack)
    }

    async fn disconnect(&mut self) {
        self.heartbeats.disconnect(self.renewer.membership()).await;
    }
}

struct Heartbeats {
    root: PathBuf,
    journal: WorkerJournal,
    tag: AgentTag,
    last_epoch: u64,
    session: Option<WorkerSession>,
    sequence: u64,
    pending: Option<Heartbeat>,
}

impl Heartbeats {
    fn open(root: &Path) -> Result<Self> {
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_agent()?;
        Ok(Self {
            root: root.to_owned(),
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
                .filter(|v| *v <= i64::MAX as u64)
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
        let ack: Ack = match capsid_cluster_protocol::request(
            &self.root,
            &membership.cluster,
            Some(membership.credentials()),
            Route::Heartbeat,
            pending,
        )
        .await
        {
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
            boot_id: report.boot_id.clone(),
            last_controller_epoch: self.last_epoch,
        };
        let connected: Connected = capsid_cluster_protocol::request(
            &self.root,
            &membership.cluster,
            Some(membership.credentials()),
            Route::Connect,
            &request,
        )
        .await?;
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
        let Some(session) = self.session else { return };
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
        let _ = tokio::time::timeout(
            DISCONNECT_TIMEOUT,
            capsid_cluster_protocol::request::<Ack>(
                &self.root,
                &membership.cluster,
                Some(membership.credentials()),
                Route::Disconnect,
                &request,
            ),
        )
        .await;
    }
}

fn label(state: &State) -> &'static str {
    match state {
        State::Starting => "starting",
        State::Connected { .. } => "connected",
        State::Disconnected { .. } => "disconnected",
        State::Unavailable { .. } => "unavailable",
        State::Stopped => "stopped",
    }
}

fn kvm_unavailable(error: kvm_ioctls::Error) -> Error {
    Error::unsupported("KVM is unavailable").with_source(error)
}

fn diagnostic(error: &Error) -> String {
    reason::of(&error)
}

pub async fn serve(host: Host, labels: Labels, connectivity: Connectivity) -> Result<()> {
    let Host {
        root,
        mode,
        drivers,
        network: network_options,
    } = host;
    network_options.validate()?;
    let _lock = membership::lock_node(&root)?;
    let root = fs::canonicalize(root)?;
    recovery::check(&root)?;
    capsid_host::atomic_json(&root.worker_connectivity(), &connectivity)?;
    protection::publish(
        &root,
        network_options.protected_addresses.iter().copied(),
        Some(network_options.dns_upstream),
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

    let mut agent = Agent::start(&root, connectivity, labels)?;
    let services =
        match Services::start(&root, mode, drivers, network_options, network, connectivity).await {
            Ok(services) => services,
            Err(error) => {
                agent.record.state = State::Unavailable {
                    reason: diagnostic(&error),
                };
                agent.save()?;
                return Err(error);
            }
        };
    let result = agent.run(&services).await;
    services.shutdown().await.and(result)
}

struct Agent {
    root: PathBuf,
    connectivity: Connectivity,
    labels: Labels,
    client: ClientState,
    record: Record,
}

impl Agent {
    fn start(root: &Path, connectivity: Connectivity, labels: Labels) -> Result<Self> {
        let client = ClientState::open(root)?;
        let membership = client.renewer.membership();
        let record = Record {
            cluster: membership.cluster.id,
            node: membership.certificate.member.node,
            agent: client.heartbeats.tag,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
            state: State::Starting,
            certificate_sha256: membership.certificate.member.certificate_sha256.clone(),
            certificate_expires_at: membership.certificate.member.expires_at,
            renewal_error: None,
            execution_error: None,
        };
        let agent = Self {
            root: root.to_owned(),
            connectivity,
            labels,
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

    async fn run(&mut self, services: &Services) -> Result<()> {
        let mut shutdown = capsid_host::Shutdown::listen()?;
        let mut previous = label(&self.record.state);
        loop {
            let report = self.report(services)?;
            let result = tokio::select! {
                () = shutdown.requested() => break,
                result = self.client.tick(report) => result,
            };
            services.update(result.as_ref().ok());
            self.observe(result)?;
            if label(&self.record.state) != previous {
                previous = label(&self.record.state);
                if matches!(
                    self.record.state,
                    State::Disconnected { .. } | State::Unavailable { .. }
                ) {
                    diagnostic::warning!("worker {}: {previous}", self.record.node);
                } else {
                    diagnostic::info!("worker {}: {previous}", self.record.node);
                }
            }

            self.record.renewal_error = self.client.renewer.error().map(str::to_owned);
            self.record.execution_error = services.execution_error();
            self.save()?;
            tokio::select! {
                () = shutdown.requested() => break,
                () = tokio::time::sleep(HEARTBEAT_INTERVAL) => {}
            }
        }

        self.client.disconnect().await;
        self.record.state = State::Stopped;
        self.save()
    }

    fn report(&self, services: &Services) -> Result<Report> {
        services.check()?;
        let mut report = services.worker.inspect()?;
        if self.connectivity.ingress() {
            report.capabilities.insert(Capability::DirectAttachments);
        }

        report.ingress = match self.connectivity {
            Connectivity::ControlOnly => None,
            Connectivity::Direct(endpoint) => Some(Ingress::Direct {
                version: versions::CLUSTER_PROTOCOL,
                endpoint: endpoint.into(),
            }),
            Connectivity::Libp2p => Some(
                services
                    .peer
                    .as_ref()
                    .ok_or_else(|| Error::internal("worker peer task missing"))?
                    .ingress()?,
            ),
        };
        if let Some(scheduling) = &mut report.scheduling {
            scheduling.labels.clone_from(&self.labels);
        }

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
            Err(error)
                if matches!(
                    error.category(),
                    Category::PermissionDenied | Category::InvalidInput
                ) =>
            {
                self.record.state = State::Unavailable {
                    reason: diagnostic(&error),
                };
                self.save()?;
                return Err(error);
            }
            Err(error) => State::Disconnected {
                reason: diagnostic(&error),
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
    worker: Enrolled,
    secrets: secret_environment::Source,
    egress: capsid_egress_authority::Authority,
    workspace_gateway: workspace::gateway::Service,
    guest_gateway: guest::gateway::Service,
    delivery: Delivery,
    attachments: Attachments,
    private: Option<private_services::Gateway>,
    ingress: Option<ServiceTask<Error>>,
    peer: Option<PeerIngress>,
}

impl Services {
    async fn start(
        root: &Path,
        mode: RuntimeMode,
        drivers: Drivers,
        network_options: NetworkOptions,
        network: Option<Network>,
        connectivity: Connectivity,
    ) -> Result<Self> {
        let secrets = secret_environment::Source::create(root.to_owned())?;
        let egress = capsid_egress_authority::Authority::start(root.to_owned())?;
        let workspace_gateway = workspace::gateway::Service::start(
            root.to_owned(),
            mode,
            workspace::gateway::Endpoint::Worker(workspaces::connector(root.to_owned())),
        );
        let guest_gateway =
            guest::gateway::Service::start(root.to_owned(), mode, guest::gateway::Endpoint::Worker);
        let kvm = kvm_ioctls::Kvm::new().map_err(kvm_unavailable)?;
        drop(kvm.create_vm().map_err(kvm_unavailable)?);
        let worker = Worker::open(WorkerConfig {
            workspace_gateway: Some(workspace_gateway.handle()),
            guest_gateway: Some(guest_gateway.handle()),
            private_gateway: connectivity.ingress().then(|| PrivateGateway {
                kind: GatewayKind::WorkerRelay,
                socket: root.private_socket(),
            }),
            ..WorkerConfig::new(Host {
                root: root.to_owned(),
                mode,
                drivers,
                network: network_options,
            })
        })?;

        let worker = Enrolled::start(
            worker,
            Authority {
                secrets: Some(secrets.clone()),
                egress: Some(egress.source()),
            },
        )?;
        let delivery = Delivery::start(root.to_owned())?;
        let attachments = Attachments::start(root.to_owned(), worker.management());
        let private = if connectivity.ingress() {
            Some(private_services::Gateway::start(root.to_owned())?)
        } else {
            None
        };
        let ingress = match connectivity {
            Connectivity::Direct(endpoint) => Some(
                ingress_server::listen(
                    root.to_owned(),
                    endpoint,
                    Some(attachments.direct(worker.management())),
                    private.as_ref().map(private_services::Gateway::context),
                )
                .await?,
            ),
            _ => None,
        };
        let peer = network
            .map(|network| {
                PeerIngress::start(
                    root.to_owned(),
                    network,
                    matches!(connectivity, Connectivity::Libp2p)
                        .then(|| attachments.direct(worker.management())),
                    private.as_ref().map(private_services::Gateway::context),
                )
            })
            .transpose()?;
        Ok(Self {
            worker,
            secrets,
            egress,
            workspace_gateway,
            guest_gateway,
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

        if let Some(peer) = &self.peer {
            peer.check()?;
        }
        self.egress.check()
    }

    fn update(&self, ack: Option<&Ack>) {
        let session = ack.map(|ack| ack.session);
        self.delivery.update(ack.map(|ack| Assignment {
            session: ack.session,
            volumes: ack.volumes,
        }));
        self.attachments.update(session);
        self.secrets.update(session);
        self.egress.source().update(session);
        self.workspace_gateway.update(session);
        self.guest_gateway.update(session);
        if let Some(private) = &self.private {
            private.update(session);
        }
    }

    fn execution_error(&self) -> Option<String> {
        self.secrets.error().or_else(|| self.delivery.error())
    }

    async fn shutdown(self) -> Result<()> {
        let delivery = self.delivery.shutdown().await;
        self.workspace_gateway.shutdown().await;
        self.guest_gateway.shutdown().await;
        let attachments = self.attachments.shutdown().await;
        let ingress = match self.ingress {
            Some(ingress) => ingress.shutdown().await,
            None => Ok(()),
        };
        let private = match self.private {
            Some(private) => private.shutdown().await,
            None => Ok(()),
        };
        let peer = match self.peer {
            Some(peer) => peer.shutdown().await,
            None => Ok(()),
        };
        delivery
            .and(attachments)
            .and(ingress)
            .and(self.egress.shutdown().await)
            .and(private)
            .and(peer)
    }
}

mod peer_ingress;

#[cfg(test)]
mod tests;
