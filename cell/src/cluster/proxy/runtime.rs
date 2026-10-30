//! One enrolled proxy process owns its listeners and reports their drain barrier.

use super::{
    super::{Role, now, private_read, transport, worker},
    routes::{Close, Observation, Poll, Snapshot},
};
use crate::versions;
use crate::{
    domain::{AgentTag, NodeId, ProcessIdentity, WorkloadId},
    host,
    network::{Backends, Destination, Endpoint, Publications, Routing},
    ports::PublishedPort,
    store::WorkerJournal,
};
use axum::http::Method;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    num::NonZeroU64,
    path::Path,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    service: String,
    ports: Vec<PublishedPort>,
}

/// Public local process status. Route capabilities and keys are stored separately.
#[derive(Serialize, Deserialize)]
pub struct Status {
    /// Stable enrolled proxy identity.
    pub node: NodeId,
    /// Durable process incarnation.
    pub agent: AgentTag,
    /// Host kernel that owns the process identity.
    pub host_boot_id: String,
    /// Exact process identity, never a PID alone.
    pub process: ProcessIdentity,
    /// Pinned workload, once the controller accepts the initial subscription.
    pub workload: Option<WorkloadId>,
    /// Last received controller incarnation.
    pub controller_epoch: u64,
    /// Last installed route generation, absent while blocked.
    pub generation: Option<u64>,
    /// Bound listeners and installed route, independent of controller connectivity.
    pub bound: bool,
    /// Whether the most recent control request succeeded.
    pub connected: bool,
    /// Captured handshakes and open connections by attempt.
    pub connections: BTreeMap<crate::domain::AttemptId, u32>,
    /// Bounded control or route diagnostic.
    pub error: Option<String>,
}

/// Inspect retained proxy status without contacting the controller or starting a process.
pub fn status(root: &Path) -> io::Result<Status> {
    let member = worker::load_membership_as(root, Role::Proxy)?;
    let mut status: Status = private_read(&root.join("proxy-status.json"))?;
    if status.node != member.certificate.member.node {
        return Err(io::Error::other("proxy status belongs to another node"));
    }
    if status.host_boot_id != host::boot_id()? || !host::process_is_live(&status.process)? {
        status.bound = false;
        status.connected = false;
        status.error = Some("proxy process is not running".into());
    }
    Ok(status)
}

/// Retry listener-release confirmation after the owning process has stopped.
/// This never starts a listener or discards another proxy incarnation's ownership.
pub async fn release(root: &Path) -> io::Result<()> {
    let _lock = worker::lock(root)?;
    let member = worker::load_membership_as(root, Role::Proxy)?;
    let mut status: Status = private_read(&root.join("proxy-status.json"))?;
    if status.node != member.certificate.member.node
        || status.host_boot_id == host::boot_id()? && host::process_is_live(&status.process)?
    {
        return Err(io::Error::other(
            "stop this proxy process before confirming listener release",
        ));
    }
    let close = Close {
        version: versions::CLUSTER,
        agent: status.agent,
        workload: status.workload,
    };
    let network = crate::cluster::p2p::Network::client(root, &member.cluster).await?;
    let closed: io::Result<serde_json::Value> = transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        Method::POST,
        "/proxy/v1/close",
        &close,
    )
    .await;
    crate::cluster::p2p::Network::finish(network, closed).await?;
    status.bound = false;
    status.connected = false;
    status.connections.clear();
    status.error = None;
    host::atomic_json(&root.join("proxy-status.json"), &status)
}

fn validate(
    snapshot: &Snapshot,
    member: &worker::Membership,
    previous: Option<&Snapshot>,
    ports: &[PublishedPort],
) -> io::Result<()> {
    if snapshot.version != versions::CLUSTER
        || snapshot.cluster != member.cluster.id
        || snapshot.node != member.certificate.member.node
        || !snapshot.route.valid()
        || snapshot.route.version != versions::STATE
        || snapshot.ingress.len() != snapshot.route.targets.len()
        || previous.is_some_and(|old| {
            old.workload != snapshot.workload
                || snapshot.epoch < old.epoch
                || snapshot.epoch == old.epoch
                    && !snapshot.stop
                    && !snapshot.route.follows(Some(&old.route))
        })
    {
        return Err(io::Error::other(
            "proxy route changed identity or moved backwards",
        ));
    }
    for target in &snapshot.route.targets {
        let config = snapshot
            .ingress
            .iter()
            .find(|c| c.target == *target)
            .ok_or_else(|| io::Error::other("proxy route is missing an ingress capability"))?;
        if config.cluster.id != member.cluster.id
            || config.cluster.ca_certificate != member.cluster.ca_certificate
            || config.workload != snapshot.workload
        {
            return Err(io::Error::other(
                "proxy ingress capability belongs to another authority",
            ));
        }
    }
    crate::ports::validate(ports)
}

/// Serve one published cluster service through direct authenticated worker connections.
/// Startup requires controller authorization. Cached routes remain usable during later outages.
pub fn serve(root: &Path, service: String, ports: Vec<PublishedPort>) -> io::Result<()> {
    crate::ports::validate(&ports)?;
    if ports.is_empty() || service.is_empty() || service.len() > 128 {
        return Err(io::Error::other(
            "proxy requires a service and explicit publications",
        ));
    }
    let _lock = worker::lock(root)?;
    if super::super::present(&root.join("recovery.pending.json"))? {
        return Err(io::Error::other(
            "finish pending proxy credential recovery before serving",
        ));
    }
    if root.join("relay-definition.json").try_exists()? {
        return Err(io::Error::other(
            "attachment relay state cannot become a service proxy; enroll a separate identity",
        ));
    }
    let mut member = worker::load_membership_as(root, Role::Proxy)?;
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let mut network =
        control.block_on(async { crate::cluster::p2p::Network::start(root, &member.cluster) })?;
    if let Some(network) = &mut network {
        network.reject_incoming();
    }
    let result = (|| {
        if super::super::present(&root.join("renewal.pending.json"))? {
            control.block_on(worker::renew_as_locked(root, Role::Proxy))?;
            member = worker::load_membership_as(root, Role::Proxy)?;
        }
        if network.is_some() {
            control.block_on(crate::cluster::peers::bind_locked(root, Role::Proxy))?;
        }
        serve_running(root, service, ports, &control, &mut member)
    })();
    control.block_on(crate::cluster::p2p::Network::finish(network, result))
}

fn serve_running(
    root: &Path,
    service: String,
    ports: Vec<PublishedPort>,
    control: &tokio::runtime::Runtime,
    member: &mut worker::Membership,
) -> io::Result<()> {
    let definition = Definition { service, ports };
    let file = root.join("proxy-definition.json");
    if file.exists() {
        let old: Definition = private_read(&file)?;
        if old.service != definition.service || old.ports != definition.ports {
            return Err(io::Error::other(
                "proxy definition is immutable; enroll another proxy identity for different bindings",
            ));
        }
    } else {
        host::atomic_json(&file, &definition)?;
    }
    let mut journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    let (agent, mut epoch) = journal.begin_proxy().map_err(io::Error::other)?;
    let client = super::super::ingress::Client::new()?;
    let stopping = Arc::new(AtomicBool::new(false));
    let signal_stop = Arc::clone(&stopping);
    let _signal = control.spawn(async move {
        use tokio::signal::unix::{SignalKind, signal};
        if let (Ok(mut term), Ok(mut interrupt)) = (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) {
            tokio::select! { _=term.recv()=>{}, _=interrupt.recv()=>{} }
            signal_stop.store(true, Ordering::Release);
        }
    });
    let routing: Routing = Arc::new(RwLock::new(Backends::default()));
    let mut publications: Option<Publications> = None;
    let mut accepted: Option<Snapshot> = None;
    let mut previous: Option<Snapshot> = match private_read(&root.join("proxy-route.json")) {
        Ok(value) => Some(value),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if let Some(cached) = &previous {
        validate(cached, member, None, &definition.ports)?;
        if cached.epoch.get() > epoch {
            return Err(io::Error::other(
                "proxy cache is newer than its accepted controller history",
            ));
        }
    }
    let mut status = Status {
        node: member.certificate.member.node,
        agent,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        workload: None,
        controller_epoch: epoch,
        generation: None,
        bound: false,
        connected: false,
        connections: BTreeMap::new(),
        error: None,
    };
    let mut sequence = NonZeroU64::MIN;
    let mut pending: Option<Poll> = None;
    let mut observation = Observation::Pending;
    let mut failure = None;
    // Publish the actor before any request can acquire remote ownership, including a lost reply.
    host::atomic_json(&root.join("proxy-status.json"), &status)?;
    let run = (|| -> io::Result<()> {
        while !stopping.load(Ordering::Acquire) {
            if member.certificate.member.expires_at <= now()? + 3600 {
                match control.block_on(worker::renew_as_locked(root, Role::Proxy)) {
                    Ok(_) => *member = worker::load_membership_as(root, Role::Proxy)?,
                    Err(error)
                        if error.kind() == io::ErrorKind::PermissionDenied
                            || member.certificate.member.expires_at <= now()? =>
                    {
                        return Err(error);
                    }
                    Err(error) => {
                        status.error = Some(error.to_string().chars().take(2048).collect())
                    }
                }
            }
            let request = pending.get_or_insert_with(|| Poll {
                version: versions::CLUSTER,
                agent,
                sequence,
                last_controller_epoch: epoch,
                service: accepted
                    .as_ref()
                    .or(previous.as_ref())
                    .map_or_else(|| definition.service.clone(), |s| s.workload.to_string()),
                ports: definition.ports.clone(),
                observation: observation.clone(),
            });
            let result: io::Result<Snapshot> = control.block_on(transport::request(
                &member.cluster,
                Some((&member.certificate.certificate, &member.key)),
                Method::POST,
                "/proxy/v1/routes",
                request,
            ));
            match result {
                Ok(snapshot) => {
                    validate(&snapshot, member, previous.as_ref(), &definition.ports)?;
                    journal
                        .accept_controller_epoch(snapshot.epoch)
                        .map_err(io::Error::other)?;
                    epoch = snapshot.epoch.get();
                    status.controller_epoch = epoch;
                    status.workload = Some(snapshot.workload);
                    status.connected = true;
                    sequence = sequence
                        .get()
                        .checked_add(1)
                        .and_then(NonZeroU64::new)
                        .ok_or_else(|| io::Error::other("proxy sequence exhausted"))?;
                    pending = None;
                    host::atomic_json(&root.join("proxy-route.json"), &snapshot)?;
                    if !snapshot.controllers.is_empty() {
                        worker::save_controllers(root, &snapshot.controllers)?;
                    }
                    previous = Some(snapshot.clone());
                    if snapshot.stop {
                        break;
                    }
                    accepted = Some(snapshot);
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::PermissionDenied
                            | io::ErrorKind::InvalidInput
                            | io::ErrorKind::AlreadyExists
                    ) =>
                {
                    return Err(error);
                }
                Err(error) => {
                    status.connected = false;
                    status.error = Some(error.to_string().chars().take(2048).collect());
                }
            }
            // A failed acceptor is fatal; its consumed error must not become a ready route.
            if let Some(ports) = publications.as_mut() {
                ports.check()?;
            }
            if let Some(snapshot) = accepted.as_ref() {
                let installed = (|| -> io::Result<()> {
                    for config in &snapshot.ingress {
                        config.install(root)?;
                    }
                    let endpoints = snapshot
                        .ingress
                        .iter()
                        .map(|config| {
                            Ok(Endpoint {
                                destination: Destination::Remote(client.endpoint(
                                    root,
                                    snapshot.workload,
                                    &config.target,
                                    config.node,
                                )?),
                                attempt: config.target.attempt,
                                ports: definition.ports.clone(),
                            })
                        })
                        .collect::<io::Result<Vec<_>>>()?;
                    if publications.is_none() {
                        let mut ports = Publications::bind(&definition.ports)?;
                        ports.start_routed(Arc::clone(&routing))?;
                        publications = Some(ports);
                    }
                    *routing
                        .write()
                        .map_err(|_| io::Error::other("proxy routing lock failed"))? =
                        Backends::new(endpoints)?;
                    super::super::ingress::retain(
                        root,
                        snapshot.workload,
                        &snapshot.route.targets,
                    )?;
                    let ports = publications
                        .as_mut()
                        .ok_or_else(|| io::Error::other("proxy listeners are missing"))?;
                    status.connections = ports.connections()?;
                    status.generation = Some(snapshot.route.generation);
                    status.bound = true;
                    observation = Observation::Serving {
                        epoch: snapshot.epoch,
                        route: snapshot.route.clone(),
                        connections: status.connections.clone(),
                    };
                    if status.connected {
                        status.error = None;
                    }
                    Ok(())
                })();
                if let Err(error) = installed {
                    *routing
                        .write()
                        .map_err(|_| io::Error::other("proxy routing lock failed"))? =
                        Backends::default();
                    observation = Observation::Pending;
                    status.generation = None;
                    status.error = Some(error.to_string().chars().take(2048).collect());
                }
            }
            host::atomic_json(&root.join("proxy-status.json"), &status)?;
            control.block_on(async { tokio::time::sleep(Duration::from_millis(500)).await });
        }
        Ok(())
    })();
    if let Err(error) = run {
        failure = Some(error);
    }
    // Listener drop joins every relay before releasing the durable controller barrier.
    drop(publications);
    status.bound = false;
    status.connections.clear();
    status.connected = false;
    host::atomic_json(&root.join("proxy-status.json"), &status)?;
    if let Some(snapshot) = accepted.as_ref().or(previous.as_ref()) {
        let close = Close {
            version: versions::CLUSTER,
            agent,
            workload: Some(snapshot.workload),
        };
        let closed: io::Result<serde_json::Value> = control.block_on(transport::request(
            &member.cluster,
            Some((&member.certificate.certificate, &member.key)),
            Method::POST,
            "/proxy/v1/close",
            &close,
        ));
        if let Err(error) = closed {
            return Err(io::Error::other(format!(
                "proxy listeners stopped; controller release remains pending: {error}"
            )));
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}
