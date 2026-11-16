use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    path::Path,
    sync::{Arc, RwLock},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::signal::unix::{SignalKind, signal};

use super::{
    super::{Role, membership, now, private_read, transport},
    routes::{Close, Observation, Poll, Released, Snapshot},
};
use crate::{
    cluster::{
        ingress::{self, Client},
        p2p::{Network, PeerTraffic},
        transport::Route,
    },
    domain::{AgentTag, AttemptId, NodeId, ProcessIdentity, PublishedPort, WorkloadId},
    error::{Category, Error, Result},
    host::{self, IgnoreNotFound, StateLayout},
    network::{Backends, Destination, Endpoint, Publications, Routing},
    reason,
    store::WorkerJournal,
    versions,
};

const STATUS: &str = "proxy-status.json";

const ROUTE: &str = "proxy-route.json";

const MAX_SERVICE_BYTES: usize = 128;

const RENEW_BEFORE: i64 = 3600;

const POLL_INTERVAL: Duration = Duration::from_millis(500);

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
    let mut status: Status = private_read(&root.join(STATUS))?;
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
    let mut status: Status = private_read(&root.join(STATUS))?;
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
    let closed: Result<Released> = transport::request(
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
    Ok(host::atomic_json(&root.join(STATUS), &status)?)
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

pub async fn serve(root: &Path, service: String, ports: Vec<PublishedPort>) -> Result<()> {
    PublishedPort::validate_all(&ports)?;
    if ports.is_empty() || service.is_empty() || service.len() > MAX_SERVICE_BYTES {
        return Err(Error::invalid(
            "proxy requires a service and explicit publications",
        ));
    }

    let _lock = membership::lock_node(root)?;
    if root.join("relay-definition.json").try_exists()? {
        return Err(Error::conflict(
            "attachment relay state cannot become a service proxy; enroll a separate identity",
        ));
    }

    let mut network = membership::start_peer(root, Role::Proxy, PeerTraffic::Control).await?;
    if let Some(network) = &mut network {
        network.reject_incoming();
    }

    let result = async {
        let definition = Definition { service, ports };
        definition.retain(root)?;
        ServiceProxy::start(root, definition)?.run().await
    }
    .await;
    Network::finish(network, result).await
}

impl Definition {
    fn retain(&self, root: &Path) -> Result<()> {
        let file = root.join("proxy-definition.json");
        match private_read::<Definition>(&file).ignore_not_found()? {
            Some(old) if old.service != self.service || old.ports != self.ports => {
                Err(Error::conflict(
                    "proxy definition is immutable; enroll another proxy identity for different bindings",
                ))
            }
            Some(_) => Ok(()),
            None => Ok(host::atomic_json(&file, self)?),
        }
    }
}

struct ServiceProxy<'a> {
    root: &'a Path,
    definition: Definition,
    member: membership::Membership,
    journal: WorkerJournal,
    client: Arc<Client>,
    agent: AgentTag,
    epoch: u64,
    sequence: NonZeroU64,
    pending: Option<Poll>,
    observation: Observation,
    routing: Routing,
    publications: Option<Publications>,
    accepted: Option<Snapshot>,
    previous: Option<Snapshot>,
    status: Status,
}

enum Next {
    Continue,
    Stop,
}

impl<'a> ServiceProxy<'a> {
    fn start(root: &'a Path, definition: Definition) -> Result<Self> {
        let member = membership::load_membership_as(root, Role::Proxy)?;
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_proxy()?;
        let previous: Option<Snapshot> = private_read(&root.join(ROUTE)).ignore_not_found()?;
        if let Some(cached) = &previous {
            validate(cached, &member, None, &definition.ports)?;
            if cached.epoch.get() > started.controller_epoch {
                return Err(Error::conflict(
                    "proxy cache is newer than its accepted controller history",
                ));
            }
        }

        let status = Status {
            node: member.certificate.member.node,
            agent: started.tag,
            host_boot_id: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
            workload: None,
            controller_epoch: started.controller_epoch,
            generation: None,
            bound: false,
            connected: false,
            connections: BTreeMap::new(),
            error: None,
        };
        let proxy = Self {
            root,
            definition,
            member,
            journal,
            client: Client::create()?,
            agent: started.tag,
            epoch: started.controller_epoch,
            sequence: NonZeroU64::MIN,
            pending: None,
            observation: Observation::Pending,
            routing: Arc::new(RwLock::new(Backends::default())),
            publications: None,
            accepted: None,
            previous,
            status,
        };
        // Publish the actor before any request can acquire remote ownership, including a lost reply.
        proxy.save()?;
        Ok(proxy)
    }

    async fn run(mut self) -> Result<()> {
        let mut term = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let served = async {
            loop {
                if let Next::Stop = self.tick().await? {
                    return Ok(());
                }

                tokio::time::sleep(POLL_INTERVAL).await;
            }
        };
        let result = tokio::select! {
            _ = term.recv() => Ok(()),
            _ = interrupt.recv() => Ok(()),
            result = served => result,
        };
        self.close(result).await
    }

    async fn tick(&mut self) -> Result<Next> {
        self.renew().await?;
        match self.poll().await {
            Ok(snapshot) => {
                if let Next::Stop = self.accept(snapshot)? {
                    return Ok(Next::Stop);
                }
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
                self.status.connected = false;
                self.status.error = Some(reason::of(&error));
            }
        }

        // A failed acceptor is fatal; its consumed error must not become a ready route.
        if let Some(ports) = self.publications.as_mut() {
            ports.check()?;
        }

        if self.accepted.is_some()
            && let Err(error) = self.install()
        {
            *self
                .routing
                .write()
                .map_err(|_| Error::internal("proxy routing lock failed"))? = Backends::default();
            self.observation = Observation::Pending;
            self.status.generation = None;
            self.status.error = Some(reason::of(&error));
        }

        self.save()?;
        Ok(Next::Continue)
    }

    async fn renew(&mut self) -> Result<()> {
        let expires_at = self.member.certificate.member.expires_at;
        if expires_at > now()? + RENEW_BEFORE {
            return Ok(());
        }

        match membership::renew_as_locked(self.root, Role::Proxy).await {
            Ok(_) => self.member = membership::load_membership_as(self.root, Role::Proxy)?,
            Err(error)
                if error.category() == Category::PermissionDenied || expires_at <= now()? =>
            {
                return Err(error);
            }
            Err(error) => self.status.error = Some(reason::of(&error)),
        }
        Ok(())
    }

    async fn poll(&mut self) -> Result<Snapshot> {
        let service = self
            .accepted
            .as_ref()
            .or(self.previous.as_ref())
            .map_or_else(
                || self.definition.service.clone(),
                |s| s.workload.to_string(),
            );
        let request = self.pending.get_or_insert_with(|| Poll {
            version: versions::CLUSTER,
            agent: self.agent,
            sequence: self.sequence,
            last_controller_epoch: self.epoch,
            service,
            ports: self.definition.ports.clone(),
            observation: self.observation.clone(),
        });
        transport::request(
            &self.member.cluster,
            Some(self.member.credentials()),
            Route::ProxyRoutes,
            request,
        )
        .await
    }

    fn accept(&mut self, snapshot: Snapshot) -> Result<Next> {
        validate(
            &snapshot,
            &self.member,
            self.previous.as_ref(),
            &self.definition.ports,
        )?;
        self.journal.accept_controller_epoch(snapshot.epoch)?;
        self.epoch = snapshot.epoch.get();
        self.status.controller_epoch = self.epoch;
        self.status.workload = Some(snapshot.workload);
        self.status.connected = true;
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("proxy sequence exhausted"))?;
        self.pending = None;
        host::atomic_json(&self.root.join(ROUTE), &snapshot)?;
        if !snapshot.controllers.is_empty() {
            membership::save_controllers(self.root, &snapshot.controllers)?;
        }

        self.previous = Some(snapshot.clone());
        if snapshot.stop {
            return Ok(Next::Stop);
        }

        self.accepted = Some(snapshot);
        Ok(Next::Continue)
    }

    fn install(&mut self) -> Result<()> {
        let snapshot = self
            .accepted
            .as_ref()
            .ok_or_else(|| Error::internal("proxy has no accepted route"))?;
        for config in &snapshot.ingress {
            config.install(self.root)?;
        }

        let endpoints = snapshot
            .ingress
            .iter()
            .map(|config| {
                Ok(Endpoint {
                    destination: Destination::Remote(self.client.endpoint(
                        self.root,
                        snapshot.workload,
                        &config.target,
                        config.node,
                    )?),
                    attempt: config.target.attempt,
                    ports: self.definition.ports.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if self.publications.is_none() {
            let mut ports = Publications::bind(&self.definition.ports)?;
            ports.start_routed(Arc::clone(&self.routing))?;
            self.publications = Some(ports);
        }

        *self
            .routing
            .write()
            .map_err(|_| Error::internal("proxy routing lock failed"))? =
            Backends::create(endpoints)?;
        ingress::retain(self.root, snapshot.workload, &snapshot.route.targets)?;
        let ports = self
            .publications
            .as_mut()
            .ok_or_else(|| Error::internal("proxy listeners are missing"))?;
        self.status.connections = ports.connections()?;
        self.status.generation = Some(snapshot.route.generation);
        self.status.bound = true;
        self.observation = Observation::Serving {
            epoch: snapshot.epoch,
            route: snapshot.route.clone(),
            connections: self.status.connections.clone(),
        };
        if self.status.connected {
            self.status.error = None;
        }
        Ok(())
    }

    fn save(&self) -> Result<()> {
        Ok(host::atomic_json(&self.root.join(STATUS), &self.status)?)
    }

    async fn close(mut self, result: Result<()>) -> Result<()> {
        // Listener drop joins every relay before releasing the durable controller barrier.
        drop(self.publications.take());
        self.status.bound = false;
        self.status.connections.clear();
        self.status.connected = false;
        self.save()?;
        if let Some(snapshot) = self.accepted.as_ref().or(self.previous.as_ref()) {
            let close = Close {
                version: versions::CLUSTER,
                agent: self.agent,
                workload: Some(snapshot.workload),
            };
            transport::request::<Released>(
                &self.member.cluster,
                Some(self.member.credentials()),
                Route::ProxyClose,
                &close,
            )
            .await
            .map_err(|error| {
                error.context("proxy listeners stopped; controller release remains pending")
            })?;
        }
        result
    }
}
