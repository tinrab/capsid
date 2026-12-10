use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{Membership, private_read};
use capsid_membership::{
    self as membership, MemberLink, Renewer,
    p2p::{Network, PeerTraffic},
};
use capsid_model::{
    AgentTag, AttemptId, NodeId, ProcessIdentity, PublishedPort, WorkloadId, cluster::Role,
    time::BootId, versions,
};
use capsid_protocol::reason;
use capsid_publication::{
    ServicePorts,
    routing::{Backends, Endpoint, Routing, Upstream},
};
use capsid_worker_journal::WorkerJournal;
use serde::{Deserialize, Serialize};
use tokio::time::{self, Instant};

use crate::{
    agent::{self, Agent},
    ingress::{self, Remote},
    routes::{Close, Observation, Released, RouteAssignment, RoutePoll},
};

const MAX_SERVICE_BYTES: usize = 128;

const POLL_INTERVAL: Duration = Duration::from_millis(500);

const WAITING_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    service: String,
    ports: Vec<PublishedPort>,
}

#[derive(Serialize, Deserialize)]
pub struct ProxyStatus {
    pub node: NodeId,

    pub agent: AgentTag,

    pub host_boot_id: BootId,

    pub process: ProcessIdentity,

    pub workload: Option<WorkloadId>,

    pub controller_epoch: u64,

    pub generation: Option<u64>,

    pub bound: bool,

    pub connected: bool,

    pub waiting: u32,

    pub connections: BTreeMap<AttemptId, u32>,

    pub error: Option<String>,
}

pub fn status(root: &StateRoot) -> Result<ProxyStatus> {
    let member = membership::load_membership(root, Role::Proxy)?;
    let mut status: ProxyStatus = private_read(&root.proxy_status())?;
    if status.node != member.certificate.member.node {
        return Err(Error::internal("proxy status belongs to another node"));
    }

    if !agent::running(&status.host_boot_id, &status.process)? {
        status.bound = false;
        status.connected = false;
        status.error = Some("proxy process is not running".into());
    }
    Ok(status)
}

pub async fn release(root: &StateRoot) -> Result<()> {
    let _lock = membership::lock(root)?;
    let member = membership::load_membership(root, Role::Proxy)?;
    let mut status: ProxyStatus = private_read(&root.proxy_status())?;
    if status.node != member.certificate.member.node
        || agent::running(&status.host_boot_id, &status.process)?
    {
        return Err(Error::conflict(
            "stop this proxy process before confirming listener release",
        ));
    }

    let close = Close {
        version: versions::CLUSTER_PROTOCOL,
        agent: status.agent,
        workload: status.workload,
    };
    let network = Network::client(root, &member.cluster).await?;
    let closed: Result<Released> =
        capsid_cluster_protocol::call(root, &member.cluster, Some(member.credentials()), &close)
            .await;
    Network::finish(network, closed).await?;
    status.bound = false;
    status.connected = false;
    status.waiting = 0;
    status.connections.clear();
    status.error = None;
    Ok(capsid_host::atomic_json(&root.proxy_status(), &status)?)
}

fn validate(
    snapshot: &RouteAssignment,
    member: &Membership,
    previous: Option<&RouteAssignment>,
    ports: &[PublishedPort],
) -> Result<()> {
    if snapshot.version != versions::CLUSTER_PROTOCOL
        || snapshot.cluster != member.cluster.id
        || snapshot.node != member.certificate.member.node
        || !snapshot.route.valid()
        || snapshot.route.version != versions::STATE_RECORD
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
    Ok(PublishedPort::validate_all(ports)?)
}

pub async fn serve(root: &StateRoot, service: String, ports: Vec<PublishedPort>) -> Result<()> {
    PublishedPort::validate_all(&ports)?;
    if ports.is_empty() || service.is_empty() || service.len() > MAX_SERVICE_BYTES {
        return Err(Error::invalid(
            "proxy requires a service and explicit publications",
        ));
    }

    let _lock = membership::lock_node(root)?;
    if root.relay_definition().try_exists()? {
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
    fn retain(&self, root: &StateRoot) -> Result<()> {
        let file = root.proxy_definition();
        match private_read::<Self>(&file).ignore_not_found()? {
            Some(old) if old.service != self.service || old.ports != self.ports => {
                Err(Error::conflict(
                    "proxy definition is immutable; enroll another proxy identity for different bindings",
                ))
            }
            Some(_) => Ok(()),
            None => Ok(capsid_host::atomic_json(&file, self)?),
        }
    }
}

struct ServiceProxy<'a> {
    root: &'a StateRoot,
    definition: Definition,
    link: MemberLink,
    renewer: Renewer,
    journal: WorkerJournal,
    agent: AgentTag,
    epoch: u64,
    sequence: NonZeroU64,
    pending: Option<RoutePoll>,
    observation: Observation,
    routing: Routing,
    publications: Option<ServicePorts>,
    accepted: Option<RouteAssignment>,
    previous: Option<RouteAssignment>,
    status: ProxyStatus,
}

enum Next {
    Continue,
    Stop,
}

impl<'a> ServiceProxy<'a> {
    fn start(root: &'a StateRoot, definition: Definition) -> Result<Self> {
        let Agent {
            renewer,
            journal,
            tag,
            controller_epoch,
            host_boot_id,
            process,
        } = Agent::begin(root)?;
        let member = renewer.membership();
        let previous: Option<RouteAssignment> =
            private_read(&root.proxy_route()).ignore_not_found()?;
        if let Some(cached) = &previous {
            validate(cached, member, None, &definition.ports)?;
            if cached.epoch.get() > controller_epoch {
                return Err(Error::conflict(
                    "proxy cache is newer than its accepted controller history",
                ));
            }
        }

        let status = ProxyStatus {
            node: member.certificate.member.node,
            agent: tag,
            host_boot_id,
            process,
            workload: None,
            controller_epoch,
            generation: None,
            bound: false,
            connected: false,
            waiting: 0,
            connections: BTreeMap::new(),
            error: None,
        };
        let proxy = Self {
            root,
            definition,
            link: MemberLink::new(root.to_owned(), Role::Proxy),
            renewer,
            journal,
            agent: tag,
            epoch: controller_epoch,
            sequence: NonZeroU64::MIN,
            pending: None,
            observation: Observation::Pending,
            routing: Routing::default(),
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
        let mut shutdown = capsid_host::Shutdown::listen()?;
        let served = async {
            loop {
                if matches!(self.tick().await?, Next::Stop) {
                    return Ok(());
                }

                self.pause().await?;
            }
        };
        let result = tokio::select! {
            () = shutdown.requested() => Ok(()),
            result = served => result,
        };
        self.close(result).await
    }

    // Until the next poll, which comes at once when a connection starts to
    // wait, so that the leader can wake the service.
    async fn pause(&mut self) -> Result<()> {
        let next = Instant::now() + POLL_INTERVAL;
        while Instant::now() < next {
            time::sleep(WAITING_INTERVAL).await;
            if let Some(ports) = self.publications.as_mut()
                && ports.counts()?.waiting > self.status.waiting
            {
                return Ok(());
            }
        }
        Ok(())
    }

    // A failed acceptor is fatal; its consumed error must not become a ready route.
    fn recount(&mut self) -> Result<()> {
        let Some(ports) = self.publications.as_mut() else {
            return Ok(());
        };
        let counts = ports.counts()?;
        self.status.waiting = counts.waiting;
        self.status.connections = counts.active;
        if let Observation::Serving {
            waiting,
            connections,
            ..
        } = &mut self.observation
        {
            *waiting = self.status.waiting;
            connections.clone_from(&self.status.connections);
        }
        Ok(())
    }

    async fn tick(&mut self) -> Result<Next> {
        self.renew().await?;
        self.recount()?;
        match self.poll().await {
            Ok(snapshot) => {
                if matches!(self.accept(snapshot)?, Next::Stop) {
                    return Ok(Next::Stop);
                }
            }
            Err(error) if agent::fatal(&error) => return Err(error),
            Err(error) => {
                self.status.connected = false;
                self.status.error = Some(reason::of(&error));
            }
        }

        if self.accepted.is_some()
            && let Err(error) = self.install()
        {
            self.routing.clear();
            self.observation = Observation::Pending;
            self.status.generation = None;
            self.status.error = Some(reason::of(&error));
        }

        self.save()?;
        Ok(Next::Continue)
    }

    async fn renew(&mut self) -> Result<()> {
        self.renewer.renew().await?;
        if let Some(error) = self.renewer.error() {
            self.status.error = Some(error.to_owned());
        }
        Ok(())
    }

    async fn poll(&mut self) -> Result<RouteAssignment> {
        let service = self
            .accepted
            .as_ref()
            .or(self.previous.as_ref())
            .map_or_else(
                || self.definition.service.clone(),
                |s| s.workload.to_string(),
            );
        let request = self.pending.get_or_insert_with(|| RoutePoll {
            version: versions::CLUSTER_PROTOCOL,
            agent: self.agent,
            sequence: self.sequence,
            last_controller_epoch: self.epoch,
            service,
            ports: self.definition.ports.clone(),
            observation: self.observation.clone(),
        });
        self.link.call_as(self.renewer.membership(), request).await
    }

    fn accept(&mut self, snapshot: RouteAssignment) -> Result<Next> {
        validate(
            &snapshot,
            self.renewer.membership(),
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
        capsid_host::atomic_json(&self.root.proxy_route(), &snapshot)?;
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
                    upstream: Upstream::Worker(Arc::new(Remote::create(
                        self.root,
                        snapshot.workload,
                        &config.target,
                        config.node,
                    )?)),
                    attempt: config.target.attempt,
                    revision: Some(config.target.revision),
                    ports: self.definition.ports.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if self.publications.is_none() {
            self.publications = Some(ServicePorts::bind(
                &self.definition.ports,
                snapshot.http.as_ref(),
                &snapshot.tcp,
                self.routing.clone(),
            )?);
        }

        self.routing
            .replace(Backends::create(endpoints, snapshot.route.split)?);
        ingress::retain(self.root, snapshot.workload, &snapshot.route.targets)?;
        let ports = self
            .publications
            .as_mut()
            .ok_or_else(|| Error::internal("proxy listeners are missing"))?;
        ports.admit(&snapshot.admission);
        let counts = ports.counts()?;
        self.status.waiting = counts.waiting;
        self.status.connections = counts.active;
        self.status.generation = Some(snapshot.route.generation);
        self.status.bound = true;
        self.observation = Observation::Serving {
            epoch: snapshot.epoch,
            route: snapshot.route.clone(),
            admission: snapshot.admission.generation,
            waiting: self.status.waiting,
            connections: self.status.connections.clone(),
        };
        if self.status.connected {
            self.status.error = None;
        }
        Ok(())
    }

    fn save(&self) -> Result<()> {
        Ok(capsid_host::atomic_json(
            &self.root.proxy_status(),
            &self.status,
        )?)
    }

    async fn close(mut self, result: Result<()>) -> Result<()> {
        // Listener drop joins every relay before releasing the durable controller barrier.
        drop(self.publications.take());
        self.status.bound = false;
        self.status.waiting = 0;
        self.status.connections.clear();
        self.status.connected = false;
        self.save()?;
        if let Some(snapshot) = self.accepted.as_ref().or(self.previous.as_ref()) {
            let close = Close {
                version: versions::CLUSTER_PROTOCOL,
                agent: self.agent,
                workload: Some(snapshot.workload),
            };
            self.link
                .call_as(self.renewer.membership(), &close)
                .await
                .map_err(|error| {
                    Error::failure(
                        error.category(),
                        "proxy listeners stopped; controller release remains pending",
                    )
                    .with_source(error)
                })?;
        }
        result
    }
}
