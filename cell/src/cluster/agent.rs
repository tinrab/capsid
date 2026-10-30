//! Enrolled worker connectivity, ordered observations, and credential renewal.

use super::{
    now, private_read,
    sessions::{Ack, Connect, Connected, Disconnect, Heartbeat, Session},
    transport,
    worker::{load_membership, renew_locked, save_controllers},
};
use crate::{
    domain::{AgentTag, ClusterId, NodeId, ProcessIdentity},
    egress::{NetworkOptions, protection},
    host,
    node::{Capability, Ingress, Inspection},
    recovery,
    store::WorkerJournal,
    supervisor::RuntimeMode,
    versions,
    worker::{Authority, DriverPaths, Runtime, Worker},
};
use axum::http::Method;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs, io,
    num::NonZeroU64,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const RENEW_BEFORE: i64 = 3600;

/// Last saved worker connectivity; none of these states prove VM termination.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    /// Startup checks have not finished.
    Starting,
    /// The controller acknowledged a report from this incarnation.
    Connected {
        /// Durable controller incarnation.
        controller_epoch: NonZeroU64,
        /// Last acknowledged observation within this session.
        sequence: NonZeroU64,
    },
    /// Connectivity failed; retained execution is not implicitly cancelled.
    Disconnected {
        /// Last connection or protocol diagnostic.
        reason: String,
    },
    /// Startup prerequisites or credentials require operator action.
    Unavailable {
        /// Diagnostic without private key or bearer credential material.
        reason: String,
    },
    /// The agent shut down normally; VM termination is separate.
    Stopped,
}

/// Persistent diagnostic snapshot of one agent process.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    /// Enrolled cluster authority.
    pub cluster: ClusterId,
    /// Persistent worker identity.
    pub node: NodeId,
    /// Monotonic process incarnation.
    pub agent: AgentTag,
    /// Kernel owning this process identity.
    pub host_boot_id: String,
    /// PID plus start ticks, never a PID alone.
    pub process: ProcessIdentity,
    /// Last saved connectivity state.
    pub state: State,
    /// Public digest of the credential last loaded by the process.
    pub certificate_sha256: String,
    /// Last loaded certificate expiry in Unix seconds.
    pub certificate_expires_at: i64,
    /// A transient renewal failure while the previous certificate remains in use.
    pub renewal_error: Option<String>,
    /// Execution polling or artifact-acquisition error while capacity reporting continues.
    #[serde(default)]
    pub execution_error: Option<String>,
}

/// Local inspection combines persisted diagnostics with actual process identity.
#[derive(Debug, Serialize, Deserialize)]
pub struct Status {
    /// Last saved process snapshot.
    pub record: Record,
    /// Whether that exact process still exists on the current kernel.
    pub process_live: bool,
    /// Persisted selection of direct, libp2p, or control-only connectivity.
    pub connectivity: super::connectivity::Connectivity,
}

/// Read local status without starting an agent, contacting KVM, or changing state.
pub fn status(root: &Path) -> io::Result<Status> {
    let record: Record = private_read(&root.join("agent-status.json"))?;
    let process_live =
        record.host_boot_id == host::boot_id()? && host::process_is_live(&record.process)?;
    let connectivity = super::connectivity::Connectivity::load(root)?;
    Ok(Status {
        record,
        process_live,
        connectivity,
    })
}

struct ClientState {
    root: PathBuf,
    journal: WorkerJournal,
    tag: AgentTag,
    last_epoch: u64,
    session: Option<Session>,
    sequence: u64,
    pending: Option<Heartbeat>,
    next_renewal: Instant,
    renewal_error: Option<String>,
}

impl ClientState {
    fn open(root: &Path) -> io::Result<Self> {
        let mut journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
        let (tag, last_epoch) = journal.begin_agent().map_err(io::Error::other)?;
        Ok(Self {
            root: root.to_owned(),
            journal,
            tag,
            last_epoch,
            session: None,
            sequence: 0,
            pending: None,
            next_renewal: Instant::now(),
            renewal_error: None,
        })
    }

    async fn tick(&mut self, report: Inspection) -> io::Result<Ack> {
        let mut membership = load_membership(&self.root)?;
        let current = now()?;
        if current >= membership.certificate.member.expires_at {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "worker certificate expired; recover credentials with the operator before restarting",
            ));
        }
        if (membership.certificate.member.expires_at - current <= RENEW_BEFORE
            || super::present(&self.root.join("renewal.pending.json"))?)
            && Instant::now() >= self.next_renewal
        {
            match renew_locked(&self.root).await {
                Ok(_) => {
                    membership = load_membership(&self.root)?;
                    self.renewal_error = None;
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput
                    ) =>
                {
                    return Err(error);
                }
                Err(error) => {
                    self.renewal_error = Some(diagnostic(&error));
                    self.next_renewal = Instant::now() + Duration::from_secs(30);
                }
            }
        }
        if self.session.is_none() {
            let request = Connect {
                protocol: versions::CLUSTER,
                agent: self.tag,
                boot_id: report.boot_id.clone(),
                last_controller_epoch: self.last_epoch,
            };
            let connected: Connected = transport::request(
                &membership.cluster,
                Some((&membership.certificate.certificate, &membership.key)),
                Method::POST,
                "/worker/v1/connect",
                &request,
            )
            .await?;
            if connected.protocol != versions::CLUSTER
                || connected.session.node != report.id
                || connected.session.agent != self.tag
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "controller returned a different worker session",
                ));
            }
            if connected.session.controller_epoch.get() < self.last_epoch {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "controller incarnation moved backwards; restore accepted controller history",
                ));
            }
            self.journal
                .accept_controller_epoch(connected.session.controller_epoch)
                .map_err(io::Error::other)?;
            if connected.session.controller_epoch.get() != self.last_epoch {
                self.sequence = 0;
                self.pending = None;
            }
            self.last_epoch = connected.session.controller_epoch.get();
            self.session = Some(connected.session);
        }
        let session = self
            .session
            .ok_or_else(|| io::Error::other("worker session was not established"))?;
        if self.pending.is_none() {
            let sequence = self
                .sequence
                .checked_add(1)
                .filter(|v| *v <= i64::MAX as u64)
                .and_then(NonZeroU64::new)
                .ok_or_else(|| io::Error::other("worker observation sequence exhausted"))?;
            self.pending = Some(Heartbeat {
                protocol: versions::CLUSTER,
                session,
                sequence,
                report,
            });
        }
        let pending = self
            .pending
            .as_ref()
            .ok_or_else(|| io::Error::other("worker report was not prepared"))?;
        let ack: Ack = match transport::request(
            &membership.cluster,
            Some((&membership.certificate.certificate, &membership.key)),
            Method::POST,
            "/worker/v1/heartbeat",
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
        if ack.protocol != versions::CLUSTER
            || ack.session != session
            || ack.sequence != pending.sequence
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "controller acknowledged a different worker observation",
            ));
        }
        self.sequence = ack.sequence.get();
        self.pending = None;
        if !ack.controllers.is_empty()
            && let Err(error) = save_controllers(&self.root, &ack.controllers)
        {
            eprintln!("worker controller list: {error}");
        }
        Ok(ack)
    }

    async fn disconnect(&mut self) {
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
        if let Ok(membership) = load_membership(&self.root) {
            let request = Disconnect {
                protocol: versions::CLUSTER,
                session,
                sequence,
            };
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                transport::request::<Ack>(
                    &membership.cluster,
                    Some((&membership.certificate.certificate, &membership.key)),
                    Method::POST,
                    "/worker/v1/disconnect",
                    &request,
                ),
            )
            .await;
        }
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

fn diagnostic(error: &io::Error) -> String {
    error.to_string().chars().take(2048).collect()
}

/// Run a KVM-qualified enrolled agent until a termination signal arrives.
/// Reconcile durably accepted worker intent; remote command delivery is separate.
/// Artifact installation requires a Tokio multi-thread runtime.
pub async fn serve(root: PathBuf, mode: RuntimeMode, paths: DriverPaths) -> io::Result<()> {
    let connectivity = super::connectivity::Connectivity::load(&root)?;
    serve_with_connectivity(
        root,
        mode,
        paths,
        Default::default(),
        connectivity,
        Default::default(),
    )
    .await
}

/// Run an enrolled worker with an explicit direct or libp2p data path.
/// Uses the same runtime requirements as [`serve`].
pub async fn serve_with_connectivity(
    root: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    labels: BTreeMap<String, String>,
    connectivity: super::connectivity::Connectivity,
    network_options: NetworkOptions,
) -> io::Result<()> {
    network_options.validate()?;
    let endpoint = match connectivity {
        super::connectivity::Connectivity::Direct(endpoint) => Some(endpoint),
        _ => None,
    };
    crate::node::validate_labels(&labels)?;
    let _lock = super::worker::lock(&root)?;
    let root = fs::canonicalize(root)?;
    recovery::check(&root)?;
    if super::present(&root.join("recovery.pending.json"))? {
        return Err(io::Error::other(
            "finish pending credential recovery before starting the worker",
        ));
    }
    let membership = load_membership(&root)?;
    host::atomic_json(&root.join("worker-connectivity.json"), &connectivity)?;
    protection::publish(
        &root,
        network_options.protected_addresses.iter().copied(),
        Some(network_options.dns_upstream),
    )?;
    let network = if matches!(connectivity, super::connectivity::Connectivity::Libp2p) {
        super::p2p::Network::start_data(&root, &membership.cluster)?
    } else {
        super::p2p::Network::start(&root, &membership.cluster)?
    };
    if matches!(connectivity, super::connectivity::Connectivity::Libp2p) {
        network
            .as_ref()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "libp2p ingress requires an enrolled peer runtime",
                )
            })?
            .require_data()?;
    }
    if super::present(&root.join("renewal.pending.json"))? {
        renew_locked(&root).await?;
    }
    if network.is_some() {
        super::peers::bind_locked(&root, super::Role::Worker).await?;
    }
    if connectivity.ingress() && !super::ingress::server_capable(&root)? {
        renew_locked(&root).await?;
    }
    let membership = load_membership(&root)?;
    let mut client = ClientState::open(&root)?;
    let mut record = Record {
        cluster: membership.cluster.id,
        node: membership.certificate.member.node,
        agent: client.tag,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        state: State::Starting,
        certificate_sha256: membership.certificate.member.certificate_sha256,
        certificate_expires_at: membership.certificate.member.expires_at,
        renewal_error: None,
        execution_error: None,
    };
    let status_path = root.join("agent-status.json");
    host::atomic_json(&status_path, &record)?;
    let secret_source = super::secret_environment::Source::create(root.clone())?;
    let egress = super::egress::Task::start(root.clone()).await?;
    let workspace_gateway = crate::workspace::gateway::Service::start(
        root.clone(),
        mode,
        crate::workspace::gateway::Endpoint::Worker,
    );
    let guest_gateway = crate::guest::gateway::Service::start(
        root.clone(),
        mode,
        crate::guest::gateway::Endpoint::Worker,
    );
    let startup = (|| {
        let kvm = kvm_ioctls::Kvm::new().map_err(io::Error::other)?;
        drop(kvm.create_vm().map_err(io::Error::other)?);
        let mut worker = Worker::open(root.clone(), mode, paths)?;
        worker.configure_network(network_options)?;
        worker.configure_workspace_gateway(workspace_gateway.handle());
        worker.configure_guest_gateway(guest_gateway.handle());
        if connectivity.ingress() {
            worker.configure_private_relay(super::private_services::socket(&root));
        }
        Runtime::start(
            worker,
            Authority {
                secrets: Some(secret_source.clone()),
                egress: Some(egress.source()),
            },
        )
    })();
    let worker = match startup {
        Ok(worker) => worker,
        Err(error) => {
            record.state = State::Unavailable {
                reason: diagnostic(&error),
            };
            host::atomic_json(&status_path, &record)?;
            return Err(error);
        }
    };
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let execution = super::execution::Task::start(root.clone())?;
    let attachments = super::attachments::worker::Task::start(root.clone(), worker.management());
    let private = if connectivity.ingress() {
        Some(super::private_services::Task::start(root.clone()).await?)
    } else {
        None
    };
    let ingress = match endpoint {
        Some(endpoint) => Some(
            super::ingress::Task::start(
                root.clone(),
                endpoint,
                Some(attachments.direct(worker.management())),
                private.as_ref().map(|task| task.context()),
            )
            .await?,
        ),
        None => None,
    };

    let peer = network
        .map(|network| {
            super::p2p::WorkerTask::start(
                root.clone(),
                network,
                matches!(connectivity, super::connectivity::Connectivity::Libp2p)
                    .then(|| attachments.direct(worker.management())),
                private.as_ref().map(|task| task.context()),
            )
        })
        .transpose()?;

    let result=async {
    let mut previous = "starting";
    loop {
        let mut report = worker.inspect()?;
        if let Some(ingress)=&ingress { ingress.check()?; }
        if let Some(private)=&private { private.check()?; }
        if let Some(peer)=&peer { peer.check()?; }
        egress.check()?;
        if connectivity.ingress() { report.capabilities.insert(Capability::DirectAttachments); }
        report.ingress=match connectivity {
            super::connectivity::Connectivity::ControlOnly => None,
            super::connectivity::Connectivity::Direct(endpoint) => Some(Ingress::Direct {
                version:versions::CLUSTER,endpoint:endpoint.into(),
            }),
            super::connectivity::Connectivity::Libp2p => Some(peer.as_ref().ok_or_else(||io::Error::other("worker peer task missing"))?.ingress()?),
        };
        if let Some(scheduling) = &mut report.scheduling {
            scheduling.labels.clone_from(&labels);
        }
        report.execution_error=report.execution_error.or_else(||secret_source.error()).or_else(||execution.error());
        let result = tokio::select! {
            _=terminate.recv()=>break,
            _=interrupt.recv()=>break,
            result=client.tick(report)=>result,
        };
        execution.update(result.as_ref().ok().map(|ack|(ack.session,ack.volumes)));
        attachments.update(result.as_ref().ok().map(|ack|ack.session));
        secret_source.update(result.as_ref().ok().map(|ack|ack.session));
        egress.source().update(result.as_ref().ok().map(|ack|ack.session));
        workspace_gateway.update(result.as_ref().ok().map(|ack|ack.session));
        guest_gateway.update(result.as_ref().ok().map(|ack|ack.session));
        if let Some(private)=&private { private.update(result.as_ref().ok().map(|ack|ack.session)); }
        match result {
            Ok(ack) => {
                record.state = State::Connected {
                    controller_epoch: ack.session.controller_epoch,
                    sequence: ack.sequence,
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput
                ) =>
            {
                record.state = State::Unavailable {
                    reason: diagnostic(&error),
                };
                host::atomic_json(&status_path, &record)?;
                return Err(error);
            }
            Err(error) => {
                record.state = State::Disconnected {
                    reason: diagnostic(&error),
                }
            }
        }
        if let Ok(member) = load_membership(&root) {
            record.certificate_sha256 = member.certificate.member.certificate_sha256;
            record.certificate_expires_at = member.certificate.member.expires_at;
        }
        if label(&record.state) != previous {
            previous = label(&record.state);
            eprintln!("worker {}: {previous}", record.node);
        }
        record.renewal_error = client.renewal_error.clone();
        record.execution_error=secret_source.error().or_else(||execution.error());
        host::atomic_json(&status_path, &record)?;
        tokio::select! {_=terminate.recv()=>break,_=interrupt.recv()=>break,_=tokio::time::sleep(Duration::from_secs(2))=>{}}
    }
    client.disconnect().await;
    record.state = State::Stopped;
    host::atomic_json(&status_path, &record)
    }.await;
    execution.shutdown().await;
    workspace_gateway.shutdown().await;
    guest_gateway.shutdown().await;
    attachments.shutdown().await;
    if let Some(ingress) = ingress {
        ingress.shutdown().await;
    }
    let private_result = match private {
        Some(private) => private.shutdown().await,
        None => Ok(()),
    };
    let peer_result = match peer {
        Some(task) => task.shutdown().await,
        None => Ok(()),
    };
    result
        .and(egress.shutdown().await)
        .and(private_result)
        .and(peer_result)
}

#[cfg(test)]
mod tests;
