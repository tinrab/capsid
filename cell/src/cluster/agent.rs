//! Enrolled worker connectivity, ordered observations, and credential renewal.

use super::{
    now, private_read,
    sessions::{Ack, Connect, Connected, Disconnect, Heartbeat, Session, VERSION},
    transport,
    worker::{load_membership, renew_locked},
};
use crate::{
    domain::{AgentTag, ClusterId, NodeId, ProcessIdentity},
    host,
    node::Inspection,
    store::WorkerJournal,
    supervisor::RuntimeMode,
    worker::{DriverPaths, Worker},
};
use axum::http::Method;
use serde::{Deserialize, Serialize};
use std::{
    io,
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
    /// Persisted selection of direct, outbound, or control-only connectivity.
    pub connectivity: super::outbound::Connectivity,
    /// Outbound availability checked against the current process and session.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outbound: Option<super::outbound::Status>,
}

/// Read local status without starting an agent, contacting KVM, or changing state.
pub fn status(root: &Path) -> io::Result<Status> {
    let record: Record = private_read(&root.join("agent-status.json"))?;
    let process_live =
        record.host_boot_id == host::boot_id()? && host::process_is_live(&record.process)?;
    let connectivity = super::outbound::Connectivity::load(root)?;
    let outbound = if let super::outbound::Connectivity::Outbound(relay) = connectivity {
        let mut status: super::outbound::Status =
            match private_read(&root.join("outbound-status.json")) {
                Ok(status) => status,
                Err(error) if error.kind() == io::ErrorKind::NotFound => super::outbound::Status {
                    relay,
                    relay_agent: None,
                    session: None,
                    connected: false,
                    error: Some("outbound worker has not started".into()),
                },
                Err(error) => return Err(error),
            };
        if status.relay != relay {
            return Err(io::Error::other(
                "outbound status belongs to another relay configuration",
            ));
        }
        let current = match record.state {
            State::Connected {
                controller_epoch, ..
            } => Some(Session {
                node: record.node,
                agent: record.agent,
                controller_epoch,
            }),
            _ => None,
        };
        if !process_live
            || current.is_none()
            || status.session != current
            || status.connected && status.relay_agent.is_none()
        {
            status.connected = false;
            status.error = Some("outbound connection has no live current worker session".into());
        }
        Some(status)
    } else {
        None
    };
    Ok(Status {
        record,
        process_live,
        connectivity,
        outbound,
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
                protocol: VERSION,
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
            if connected.protocol != VERSION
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
                protocol: VERSION,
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
        if ack.protocol != VERSION || ack.session != session || ack.sequence != pending.sequence {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "controller acknowledged a different worker observation",
            ));
        }
        self.sequence = ack.sequence.get();
        self.pending = None;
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
                protocol: VERSION,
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
    let connectivity = super::outbound::Connectivity::load(&root)?;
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

/// Run an enrolled worker with an explicit direct or outbound data path.
/// Uses the same runtime requirements as [`serve`].
pub async fn serve_with_connectivity(
    root: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    labels: std::collections::BTreeMap<String, String>,
    connectivity: super::outbound::Connectivity,
    network_options: crate::egress::NetworkOptions,
) -> io::Result<()> {
    network_options.validate()?;
    let endpoint = match connectivity {
        super::outbound::Connectivity::Direct(endpoint) => Some(endpoint),
        _ => None,
    };
    crate::node::validate_labels(&labels)?;
    let _lock = super::worker::lock(&root)?;
    let root = std::fs::canonicalize(root)?;
    crate::recovery::check(&root)?;
    if super::present(&root.join("recovery.pending.json"))? {
        return Err(io::Error::other(
            "finish pending credential recovery before starting the worker",
        ));
    }
    let membership = load_membership(&root)?;
    host::atomic_json(&root.join("worker-connectivity.json"), &connectivity)?;
    crate::egress::protection::publish(
        &root,
        network_options.protected_addresses.iter().copied(),
        Some(network_options.dns_upstream),
    )?;
    let network = if matches!(connectivity, super::outbound::Connectivity::Libp2p) {
        super::p2p::Network::start_data(&root, &membership.cluster)?
    } else {
        super::p2p::Network::start(&root, &membership.cluster)?
    };
    if matches!(connectivity, super::outbound::Connectivity::Libp2p) {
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
    let secret_source = super::secret_environment::Source::new(root.clone())?;
    let egress = super::egress::Task::start(root.clone()).await?;
    let workspace_gateway = crate::workspace::gateway::Service::start(
        root.clone(),
        mode,
        crate::workspace::gateway::Endpoint::Worker,
    );
    let startup = (|| {
        let kvm = kvm_ioctls::Kvm::new().map_err(io::Error::other)?;
        drop(kvm.create_vm().map_err(io::Error::other)?);
        let mut worker = Worker::open(root.clone(), mode, paths)?;
        worker.configure_network(network_options)?;
        worker.configure_workspace_gateway(workspace_gateway.handle());
        if connectivity.ingress() {
            worker.configure_private_relay(super::private_services::socket(&root));
        }
        worker.configure_remote_secret_source(secret_source.clone());
        worker.configure_remote_egress(egress.source());
        crate::worker::Runtime::start(worker)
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
    let outbound = match connectivity {
        super::outbound::Connectivity::Outbound(relay) => Some(super::outbound::Task::start(
            root.clone(),
            relay,
            attachments.direct(worker.management()),
            private
                .as_ref()
                .ok_or_else(|| io::Error::other("outbound worker requires its private gateway"))?
                .context(),
        )?),
        _ => None,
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
                matches!(connectivity, super::outbound::Connectivity::Libp2p)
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
        if connectivity.ingress() { report.attachment_version=Some(super::attachments::DIRECT_CAPABILITY); }
        report.ingress=match connectivity {
            super::outbound::Connectivity::ControlOnly => None,
            super::outbound::Connectivity::Direct(endpoint) => Some(crate::node::Ingress::Direct {
                version:super::ingress::VERSION,endpoint:endpoint.into(),
            }),
            super::outbound::Connectivity::Outbound(relay) => Some(crate::node::Ingress::Outbound {
                version:super::ingress::VERSION,relay:relay.node,endpoint:relay.endpoint.into(),
                connected:outbound.as_ref().ok_or_else(||io::Error::other("outbound worker task missing"))?.connected()?,
            }),
            super::outbound::Connectivity::Libp2p => Some(peer.as_ref().ok_or_else(||io::Error::other("worker peer task missing"))?.ingress()?),
        };
        if let Some(scheduling) = &mut report.scheduling {
            scheduling.labels.clone_from(&labels);
        }
        report.execution_error=report.execution_error.or_else(||execution.error());
        let result = tokio::select! {
            _=terminate.recv()=>break,
            _=interrupt.recv()=>break,
            result=client.tick(report)=>result,
        };
        execution.update(result.as_ref().ok().map(|ack|(ack.session,ack.volume_version == Some(crate::remote_volumes::VERSION))));
        attachments.update(result.as_ref().ok().map(|ack|ack.session));
        secret_source.update(result.as_ref().ok().map(|ack|ack.session));
        egress.source().update(result.as_ref().ok().map(|ack|ack.session));
        workspace_gateway.update(result.as_ref().ok().map(|ack|ack.session));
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
    let outbound_result = match outbound {
        Some(task) => task.shutdown().await,
        None => Ok(()),
    };
    execution.shutdown().await;
    workspace_gateway.shutdown().await;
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
        .and(outbound_result)
        .and(egress.shutdown().await)
        .and(private_result)
        .and(peer_result)
}

#[cfg(test)]
mod tests {
    use super::super::{Enrollment, Role, Service, pki, registry::Registry, worker::Membership};
    use super::*;
    use crate::node::Capacity;
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    async fn fixture(
        age: i64,
    ) -> std::result::Result<
        (tempfile::TempDir, Service, PathBuf, Inspection),
        Box<dyn std::error::Error>,
    > {
        let root = tempfile::tempdir()?;
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let endpoint = listener.local_addr()?.try_into()?;
        drop(listener);
        let service = Service::default();
        let info = service
            .initialize(
                root.path(),
                NodeId::new(),
                endpoint,
                crate::cluster::ControlTransport::Tcp,
            )
            .await?;
        let identity = transport::identity(root.path())?;
        let worker = root.path().join("worker");
        crate::supervisor::private_directory(&worker)?;
        let mut journal = WorkerJournal::open(&worker.join("worker.db"))?;
        journal.join_cluster(
            info.id,
            &super::super::digest(info.ca_certificate.as_bytes()),
            Role::Worker,
        )?;
        let node = journal.node_id()?;
        drop(journal);
        let key = rcgen::KeyPair::generate()?;
        let past = now()? - age;
        let mut registry = Registry::open(&root.path().join("cluster"), &identity)?;
        let grant = registry.token(Role::Worker, 900, past)?;
        let certificate = registry.enroll(
            &Enrollment {
                cluster: info.id,
                node,
                role: Role::Worker,
                token: grant.token,
                csr: pki::csr(&key)?,
            },
            past,
        )?;
        host::atomic_json(
            &worker.join("membership.json"),
            &Membership {
                cluster: info,
                key: key.serialize_pem(),
                certificate,
            },
        )?;
        let report = Inspection {
            peer_network: None,
            ingress: None,
            remote_volume_version: None,
            management_version: None,
            remote_copy_version: None,
            workspace_data_version: None,
            workspace_storage_version: None,
            attachment_version: None,
            scheduling: None,
            private_network_version: None,
            secret_environment_version: None,
            restricted_egress_version: None,
            execution_version: Some(crate::execution::VERSION),
            execution_error: None,
            id: node,
            boot_id: host::boot_id()?,
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtime: "firecracker".into(),
            diagnostic_unjailed: true,
            capacity: Capacity {
                logical_cpus: 2,
                memory_total_mib: 1024,
                memory_available_mib: 512,
                storage_total_bytes: 4096,
                storage_available_bytes: 2048,
            },
        };
        Ok((root, service, worker, report))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn worker_admission_uses_current_execution_and_job_capabilities() -> Result {
        let (root, service, worker, mut report) = fixture(1800).await?;
        report.scheduling = Some(crate::node::Scheduling {
            history_version: None,
            jobs_version: Some(crate::job::REMOTE_VERSION),
            version: crate::workload::PLACEMENT_VERSION,
            labels: Default::default(),
            public_egress: false,
            overhead_mib: 128,
            public_egress_mib: 0,
        });
        let mut client = ClientState::open(&worker)?;
        client.tick(report.clone()).await?;
        super::super::require_worker(root.path(), report.id)?;
        super::super::require_job_worker(root.path(), report.id)?;
        report.execution_version = Some(crate::execution::VERSION + 1);
        client.tick(report.clone()).await?;
        assert!(super::super::require_worker(root.path(), report.id).is_err());
        assert!(super::super::require_job_worker(root.path(), report.id).is_err());
        service.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_tls_agent_renews_its_key_reconnects_and_fences_a_previous_incarnation() -> Result
    {
        let (root, service, worker, report) = fixture(24 * 3600 - 1800).await?;
        let before = load_membership(&worker)?;
        let old_key = super::super::digest(before.key.as_bytes());
        let mut client = ClientState::open(&worker)?;
        let first = client.tick(report.clone()).await?;
        let after = load_membership(&worker)?;
        assert_eq!(first.session.node, report.id);
        assert_ne!(
            after.certificate.member.certificate_sha256,
            before.certificate.member.certificate_sha256
        );
        assert_ne!(super::super::digest(after.key.as_bytes()), old_key);
        assert!(!worker.join("renewal.pending.json").exists());
        assert_eq!(
            service.nodes(root.path().to_owned()).await?[0].availability,
            super::super::Availability::Online
        );
        service.shutdown().await;
        let restarted = Service::default();
        restarted
            .resume(root.path(), after.cluster.controller_node)
            .await?;
        assert!(client.tick(report.clone()).await.is_err());
        let second = client.tick(report.clone()).await?;
        assert!(second.session.controller_epoch > first.session.controller_epoch);
        assert_eq!(second.session.agent, first.session.agent);
        drop(client);
        let mut newer = ClientState::open(&worker)?;
        let third = newer.tick(report.clone()).await?;
        assert!(third.session.agent.generation > second.session.agent.generation);
        let delayed = Heartbeat {
            protocol: VERSION,
            session: second.session,
            sequence: NonZeroU64::new(2).ok_or("zero")?,
            report,
        };
        let error = transport::request::<Ack>(
            &after.cluster,
            Some((&after.certificate.certificate, &after.key)),
            Method::POST,
            "/worker/v1/heartbeat",
            &delayed,
        )
        .await
        .err()
        .ok_or("accepted stale incarnation")?;
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_ne!(third.session.agent.id, second.session.agent.id);
        newer.disconnect().await;
        assert_eq!(
            restarted.nodes(root.path().to_owned()).await?[0].availability,
            super::super::Availability::Offline
        );
        restarted.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn agent_resumes_an_accepted_pending_renewal_before_the_regular_renewal_window() -> Result
    {
        let (root, service, worker, report) = fixture(0).await?;
        let before = load_membership(&worker)?;
        let key = rcgen::KeyPair::generate()?;
        let request = super::super::Renewal {
            request_id: crate::domain::RequestId::new(),
            csr: pki::csr(&key)?,
        };
        host::atomic_json(
            &worker.join("renewal.pending.json"),
            &serde_json::json!({"request":request,"key":key.serialize_pem()}),
        )?;
        let accepted: super::super::Certificate = transport::request(
            &before.cluster,
            Some((&before.certificate.certificate, &before.key)),
            Method::POST,
            "/worker/v1/renew",
            &request,
        )
        .await?;
        assert!(before.certificate.member.expires_at - now()? > RENEW_BEFORE);
        let mut client = ClientState::open(&worker)?;
        client.tick(report).await?;
        let after = load_membership(&worker)?;
        assert_eq!(
            after.certificate.member.certificate_sha256,
            accepted.member.certificate_sha256
        );
        assert!(!worker.join("renewal.pending.json").exists());
        let connection = rusqlite::Connection::open(root.path().join("cluster/registry.db"))?;
        assert_eq!(
            connection.query_row("SELECT count(*) FROM certificates", [], |r| r
                .get::<_, u32>(0))?,
            2
        );
        service.shutdown().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn expired_worker_credentials_are_fenced_without_reenrollment_or_session_creation()
    -> Result {
        let (root, service, worker, report) = fixture(2 * 24 * 3600).await?;
        let original = std::fs::read(worker.join("membership.json"))?;
        let mut client = ClientState::open(&worker)?;
        assert_eq!(
            client
                .tick(report)
                .await
                .err()
                .ok_or("accepted expired credential")?
                .kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            super::super::digest(&std::fs::read(worker.join("membership.json"))?),
            super::super::digest(&original)
        );
        assert!(!worker.join("renewal.pending.json").exists());
        assert_eq!(
            service.nodes(root.path().to_owned()).await?[0].availability,
            super::super::Availability::NeverConnected
        );
        service.shutdown().await;
        Ok(())
    }
}
