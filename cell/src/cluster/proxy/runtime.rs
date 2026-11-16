use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    path::Path,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};

use super::{
    super::{Role, membership, now, private_read, transport},
    routes::{Close, Observation, Poll, Snapshot},
};
use crate::{
    cluster::{p2p::Network, peers, transport::Route},
    domain::{AgentTag, AttemptId, NodeId, ProcessIdentity, PublishedPort, WorkloadId},
    error::{Category, Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    network::{Backends, Destination, Endpoint, Publications, Routing},
    reason,
    store::WorkerJournal,
    versions,
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    service: String,
    ports: Vec<PublishedPort>,
}

#[derive(Serialize, Deserialize)]
pub struct Status {
    pub node: NodeId,

    pub agent: AgentTag,

    pub host_boot_id: String,

    pub process: ProcessIdentity,

    pub workload: Option<WorkloadId>,

    pub controller_epoch: u64,

    pub generation: Option<u64>,

    pub bound: bool,

    pub connected: bool,

    pub connections: BTreeMap<AttemptId, u32>,

    pub error: Option<String>,
}

pub fn status(root: &Path) -> Result<Status> {
    let member = membership::load_membership_as(root, Role::Proxy)?;
    let mut status: Status = private_read(&root.join("proxy-status.json"))?;
    if status.node != member.certificate.member.node {
        return Err(Error::internal("proxy status belongs to another node"));
    }

    if status.host_boot_id != host::boot_id()? || !host::process_is_live(&status.process)? {
        status.bound = false;
        status.connected = false;
        status.error = Some("proxy process is not running".into());
    }
    Ok(status)
}

pub async fn release(root: &Path) -> Result<()> {
    let _lock = membership::lock(root)?;
    let member = membership::load_membership_as(root, Role::Proxy)?;
    let mut status: Status = private_read(&root.join("proxy-status.json"))?;
    if status.node != member.certificate.member.node
        || status.host_boot_id == host::boot_id()? && host::process_is_live(&status.process)?
    {
        return Err(Error::internal(
            "stop this proxy process before confirming listener release",
        ));
    }

    let close = Close {
        version: versions::CLUSTER,
        agent: status.agent,
        workload: status.workload,
    };
    let network = Network::client(root, &member.cluster).await?;
    let closed: Result<serde_json::Value> = transport::request(
        &member.cluster,
        Some(member.credentials()),
        Route::ProxyClose,
        &close,
    )
    .await;
    Network::finish(network, closed).await?;
    status.bound = false;
    status.connected = false;
    status.connections.clear();
    status.error = None;
    Ok(host::atomic_json(&root.join("proxy-status.json"), &status)?)
}

fn validate(
    snapshot: &Snapshot,
    member: &membership::Membership,
    previous: Option<&Snapshot>,
    ports: &[PublishedPort],
) -> Result<()> {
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
        return Err(Error::internal(
            "proxy route changed identity or moved backwards",
        ));
    }

    for target in &snapshot.route.targets {
        let config = snapshot
            .ingress
            .iter()
            .find(|c| c.target == *target)
            .ok_or_else(|| Error::internal("proxy route is missing an ingress capability"))?;
        if config.cluster.id != member.cluster.id
            || config.cluster.ca_certificate != member.cluster.ca_certificate
            || config.workload != snapshot.workload
        {
            return Err(Error::internal(
                "proxy ingress capability belongs to another authority",
            ));
        }
    }
    PublishedPort::validate_all(ports)
}

pub fn serve(root: &Path, service: String, ports: Vec<PublishedPort>) -> Result<()> {
    PublishedPort::validate_all(&ports)?;
    if ports.is_empty() || service.is_empty() || service.len() > 128 {
        return Err(Error::internal(
            "proxy requires a service and explicit publications",
        ));
    }

    let _lock = membership::lock(root)?;
    if super::super::present(&root.recovery_pending())? {
        return Err(Error::internal(
            "finish pending proxy credential recovery before serving",
        ));
    }

    if root.join("relay-definition.json").try_exists()? {
        return Err(Error::internal(
            "attachment relay state cannot become a service proxy; enroll a separate identity",
        ));
    }

    let mut member = membership::load_membership_as(root, Role::Proxy)?;
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let mut network = control.block_on(async { Network::start(root, &member.cluster) })?;
    if let Some(network) = &mut network {
        network.reject_incoming();
    }

    let result = (|| {
        if super::super::present(&root.renewal_pending())? {
            control.block_on(membership::renew_as_locked(root, Role::Proxy))?;
            member = membership::load_membership_as(root, Role::Proxy)?;
        }

        if network.is_some() {
            control.block_on(peers::bind_locked(root, Role::Proxy))?;
        }
        serve_running(root, service, ports, &control, &mut member)
    })();
    control.block_on(Network::finish(network, result))
}

fn serve_running(
    root: &Path,
    service: String,
    ports: Vec<PublishedPort>,
    control: &tokio::runtime::Runtime,
    member: &mut membership::Membership,
) -> Result<()> {
    let definition = Definition { service, ports };
    let file = root.join("proxy-definition.json");
    if file.exists() {
        let old: Definition = private_read(&file)?;
        if old.service != definition.service || old.ports != definition.ports {
            return Err(Error::internal(
                "proxy definition is immutable; enroll another proxy identity for different bindings",
            ));
        }
    } else {
        host::atomic_json(&file, &definition)?;
    }

    let mut journal = WorkerJournal::open(&root.worker_db())?;
    let started = journal.begin_proxy()?;
    let agent = started.tag;
    let mut epoch = started.controller_epoch;
    let client = super::super::ingress::Client::create()?;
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
    let mut previous: Option<Snapshot> =
        private_read(&root.join("proxy-route.json")).ignore_not_found()?;
    if let Some(cached) = &previous {
        validate(cached, member, None, &definition.ports)?;
        if cached.epoch.get() > epoch {
            return Err(Error::internal(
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
    let run = (|| -> Result<()> {
        while !stopping.load(Ordering::Acquire) {
            if member.certificate.member.expires_at <= now()? + 3600 {
                match control.block_on(membership::renew_as_locked(root, Role::Proxy)) {
                    Ok(_) => *member = membership::load_membership_as(root, Role::Proxy)?,
                    Err(error)
                        if error.category() == Category::PermissionDenied
                            || member.certificate.member.expires_at <= now()? =>
                    {
                        return Err(error);
                    }
                    Err(error) => status.error = Some(reason::of(&error)),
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
            let result: Result<Snapshot> = control.block_on(transport::request(
                &member.cluster,
                Some(member.credentials()),
                Route::ProxyRoutes,
                request,
            ));
            match result {
                Ok(snapshot) => {
                    validate(&snapshot, member, previous.as_ref(), &definition.ports)?;
                    journal.accept_controller_epoch(snapshot.epoch)?;
                    epoch = snapshot.epoch.get();
                    status.controller_epoch = epoch;
                    status.workload = Some(snapshot.workload);
                    status.connected = true;
                    sequence = sequence
                        .get()
                        .checked_add(1)
                        .and_then(NonZeroU64::new)
                        .ok_or_else(|| Error::internal("proxy sequence exhausted"))?;
                    pending = None;
                    host::atomic_json(&root.join("proxy-route.json"), &snapshot)?;
                    if !snapshot.controllers.is_empty() {
                        membership::save_controllers(root, &snapshot.controllers)?;
                    }

                    previous = Some(snapshot.clone());
                    if snapshot.stop {
                        break;
                    }

                    accepted = Some(snapshot);
                }
                Err(error)
                    if matches!(
                        error.category(),
                        Category::PermissionDenied | Category::InvalidInput | Category::Conflict
                    ) =>
                {
                    return Err(error);
                }
                Err(error) => {
                    status.connected = false;
                    status.error = Some(reason::of(&error));
                }
            }

            // A failed acceptor is fatal; its consumed error must not become a ready route.
            if let Some(ports) = publications.as_mut() {
                ports.check()?;
            }

            if let Some(snapshot) = accepted.as_ref() {
                let installed = (|| -> Result<()> {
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
                        .collect::<Result<Vec<_>>>()?;
                    if publications.is_none() {
                        let mut ports = Publications::bind(&definition.ports)?;
                        ports.start_routed(Arc::clone(&routing))?;
                        publications = Some(ports);
                    }

                    *routing
                        .write()
                        .map_err(|_| Error::internal("proxy routing lock failed"))? =
                        Backends::create(endpoints)?;
                    super::super::ingress::retain(
                        root,
                        snapshot.workload,
                        &snapshot.route.targets,
                    )?;
                    let ports = publications
                        .as_mut()
                        .ok_or_else(|| Error::internal("proxy listeners are missing"))?;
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
                        .map_err(|_| Error::internal("proxy routing lock failed"))? =
                        Backends::default();
                    observation = Observation::Pending;
                    status.generation = None;
                    status.error = Some(reason::of(&error));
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
        let closed: Result<serde_json::Value> = control.block_on(transport::request(
            &member.cluster,
            Some(member.credentials()),
            Route::ProxyClose,
            &close,
        ));
        if let Err(error) = closed {
            return Err(Error::internal(format!(
                "proxy listeners stopped; controller release remains pending: {error}"
            )));
        }
    }

    if let Some(error) = failure {
        return Err(error);
    }
    Ok(())
}
