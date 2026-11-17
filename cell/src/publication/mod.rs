mod http;
mod listener;
pub(crate) mod routing;
mod tcp;
pub(crate) mod wire;

use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, OpenOptions, TryLockError},
    io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Child, Stdio},
    thread,
    time::{Duration, Instant},
};

use cell_protocol::ErrorReport;
use serde::{Deserialize, Serialize};
pub(crate) use tcp::TcpPorts;
use wire::{Route, Snapshot};

use self::{
    http::HttpPorts,
    routing::{Backends, Endpoint, Routing, Upstream},
};
use crate::{
    cluster::{self, ingress::Remote, proxy::routes},
    controller::Context,
    diagnostic,
    domain::{Instance, InstanceId, ProcessIdentity, PublishedPort, WorkloadId, restart::BootTime},
    error::{Error, Result},
    fault,
    host::{
        self, IgnoreNotFound, StateLayout,
        internal::{Invocation, Task},
    },
    reason,
    runtime::{Channel, Purpose},
    store::ControllerStore,
    supervisor::SupervisorConfig,
    versions,
    workload::{
        HttpInspection, Lifecycle, Placement, Publication, PublicationTarget, Replica, Revision,
        State, Workload,
    },
};

const RETRY_INTERVAL: Duration = Duration::from_secs(1);

const READ_BUSY_TIMEOUT: Duration = Duration::from_millis(50);

// How old a publisher's connection sample may be before observers ignore it.
pub const SAMPLE_MAX_AGE_MS: u64 = 5_000;

pub(crate) struct ConnectionSample {
    pub http: Option<HttpInspection>,
    pub process: ProcessIdentity,
    pub route_generation: u64,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<crate::domain::AttemptId, u32>,
    pub collected_at: BootTime,
}

pub(crate) fn connection_sample(
    root: &Path,
    id: WorkloadId,
    minimum: &BootTime,
    now: &BootTime,
) -> Result<ConnectionSample> {
    let snapshot =
        read_snapshot(root, id)?.ok_or_else(|| Error::internal("publication sample is missing"))?;
    if !alive(&snapshot)? || !snapshot.bound || snapshot.error.is_some() {
        return Err(Error::internal(
            "publication owner is unavailable or has an error",
        ));
    }

    let metrics = snapshot
        .metrics
        .ok_or_else(|| Error::internal("publisher does not supply complete connection samples"))?;
    if metrics.version != versions::STATE_RECORD
        || !metrics.collected_at.reached_by(now)
        || !minimum.reached_by(&metrics.collected_at)
        || now.millis.saturating_sub(metrics.collected_at.millis) > SAMPLE_MAX_AGE_MS
    {
        return Err(Error::internal(
            "publication sample is stale or precedes this observer",
        ));
    }

    let route = Route::read(&directory(root, id).join("route.json"))?;
    if !route.valid()
        || route.generation != snapshot.generation
        || route.targets != snapshot.targets
    {
        return Err(Error::internal(
            "publisher has not acknowledged the current route",
        ));
    }
    Ok(ConnectionSample {
        http: snapshot.http,
        process: snapshot.process,
        route_generation: snapshot.generation,
        targets: snapshot.targets,
        connections: snapshot.connections,
        collected_at: metrics.collected_at,
    })
}

pub(crate) const RESERVATION_MIB: u64 = 32;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u32,
    workload: WorkloadId,
    ports: Vec<PublishedPort>,
    #[serde(default)]
    http: Option<crate::workload::Http>,
}

fn directory(root: &Path, id: WorkloadId) -> PathBuf {
    root.join("publishers").join(id.to_string())
}

fn read_snapshot(root: &Path, id: WorkloadId) -> Result<Option<Snapshot>> {
    Snapshot::read(&directory(root, id).join("status.json"), id).ignore_not_found()
}

fn alive(snapshot: &Snapshot) -> Result<bool> {
    Ok(snapshot.host_boot_id == host::boot_id()? && host::process_is_live(&snapshot.process)?)
}

pub(crate) fn inspect(root: &Path, id: WorkloadId) -> Result<Publication> {
    let mut publication = local_inspect(root, id)?;
    routes::merge(root, id, &mut publication)?;
    Ok(publication)
}

fn local_inspect(root: &Path, id: WorkloadId) -> Result<Publication> {
    let snapshot = read_snapshot(root, id)?;
    if let Some(snapshot) = snapshot
        && alive(&snapshot)?
    {
        return Ok(Publication {
            sampled_at: snapshot.metrics.map(|metrics| metrics.collected_at),
            http: snapshot.http,
            generation: Some(snapshot.generation),
            targets: snapshot.targets,
            bound: snapshot.bound,
            process: Some(snapshot.process),
            connections: snapshot.connections,
            error: snapshot.error,
        });
    }
    Ok(Publication {
        sampled_at: None,
        http: None,
        generation: None,
        targets: Vec::new(),
        bound: false,
        process: None,
        connections: BTreeMap::new(),
        error: Some("service publisher is pending or recovering".into()),
    })
}

pub(crate) fn stopped(root: &Path, id: WorkloadId) -> Result<bool> {
    Ok(local_stopped(root, id)? && routes::stopped(root, id)?)
}

fn local_stopped(root: &Path, id: WorkloadId) -> Result<bool> {
    if read_snapshot(root, id)?
        .as_ref()
        .map(alive)
        .transpose()?
        .unwrap_or(false)
    {
        return Ok(false);
    }

    let path = directory(root, id).join("serve.lock");
    let Some(file) = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
        .ignore_not_found()?
    else {
        return Ok(true);
    };
    match file.try_lock() {
        Ok(()) => {
            file.unlock()?;
            Ok(true)
        }
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e.into()),
    }
}

fn mirror(root: &Path, id: WorkloadId, route: &Route) -> Result<()> {
    let path = directory(root, id).join("route.json");
    match Route::read(&path) {
        Ok(old) if old == *route => Ok(()),
        Ok(_) => Ok(route.write(&path)?),
        Err(error) if error.is_not_found() => Ok(route.write(&path)?),
        Err(error) => Err(error),
    }
}

pub(crate) fn acknowledged(root: &Path, id: WorkloadId) -> Result<Option<Publication>> {
    let Some(route) = Route::read(&directory(root, id).join("route.json")).ignore_not_found()?
    else {
        return Ok(None);
    };
    let publication = inspect(root, id)?;
    Ok((publication.bound
        && publication.error.is_none()
        && publication.generation == Some(route.generation)
        && publication.targets == route.targets)
        .then_some(publication))
}

pub(crate) fn withdrawn(
    root: &Path,
    id: WorkloadId,
    instances: &[InstanceId],
) -> Result<Option<Publication>> {
    let Some(route) = Route::read(&directory(root, id).join("route.json")).ignore_not_found()?
    else {
        return Ok(None);
    };
    // A late bootstrap must also load a route that excludes these instances.
    if route
        .targets
        .iter()
        .any(|target| instances.contains(&target.instance))
    {
        return Ok(None);
    }

    let publication = inspect(root, id)?;
    if publication.process.is_some() {
        return Ok((publication.generation == Some(route.generation)
            && publication.targets == route.targets)
            .then_some(publication));
    }
    Ok(stopped(root, id)?.then_some(publication))
}

pub(crate) struct Controller {
    root: PathBuf,
    cell: PathBuf,
    children: Vec<Child>,
    retries: HashMap<WorkloadId, Instant>,
}

impl Controller {
    pub fn open(root: &Path, cell: PathBuf) -> Result<Self> {
        host::private_directory(&root.join("publishers"))?;
        Ok(Self {
            root: root.into(),
            cell,
            children: Vec::new(),
            retries: HashMap::new(),
        })
    }

    pub fn poll(&mut self, context: &mut Context<'_>) -> Result<()> {
        let store = &mut *context.store;
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let workloads = store.list_workloads()?;
        self.retries
            .retain(|id, _| workloads.iter().any(|w| w.id == *id));
        for workload in workloads {
            if !workload.managed_publications() {
                continue;
            }

            let revision = store.find_workload_revision(workload.revision)?;
            if revision.spec.launch.published_ports.is_empty() {
                continue;
            }
            if let Err(error) = self.publish(store, &workload, &revision) {
                diagnostic::error!("service publisher {}: {}", workload.id, error.report());
            }
        }
        Ok(())
    }

    pub fn withdraw(&mut self) -> Result<()> {
        for entry in fs::read_dir(self.root.join("publishers"))? {
            let entry = entry?;
            let Some(id) = entry
                .file_name()
                .to_str()
                .and_then(|name| name.parse::<WorkloadId>().ok())
            else {
                continue;
            };
            let dir = entry.path();
            if !dir.join("stop.json").exists() && !local_stopped(&self.root, id)? {
                host::atomic_json(
                    &dir.join("stop.json"),
                    &serde_json::json!({"version":versions::STATE_RECORD,"workload":id}),
                )?;
            }
        }
        Ok(())
    }

    fn publish(
        &mut self,
        store: &mut ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> Result<()> {
        let dir = directory(&self.root, workload.id);
        host::private_directory(&dir)?;
        if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
            if !dir.join("stop.json").exists() {
                host::atomic_json(
                    &dir.join("stop.json"),
                    &serde_json::json!({"version":versions::STATE_RECORD,"workload":workload.id}),
                )?;
            }

            cluster::ingress::retain(&self.root, workload.id, &[])?;
            return Ok(());
        }

        // A publisher withdrawn while another controller led may serve again.
        if dir.join("stop.json").exists() && local_stopped(&self.root, workload.id)? {
            fs::remove_file(dir.join("stop.json"))?;
        }

        let config = write_config(&dir, workload, revision)?;
        if config.http.is_some() {
            write_http_policy(&dir, store, workload)?;
        }

        let ready = self.ready_targets(store, workload, revision)?;
        self.ensure_publisher(workload.id)?;
        let route = store.publish_route(workload.id, ready.clone())?;
        mirror(&self.root, workload.id, &route)?;
        cluster::ingress::retain(&self.root, workload.id, &ready)?;
        Ok(())
    }

    fn ready_targets(
        &self,
        store: &ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> Result<Vec<PublicationTarget>> {
        let nodes = if matches!(revision.spec.placement, Placement::Cluster { .. }) {
            cluster::placement_candidates(&self.root, &Default::default())?
        } else {
            Vec::new()
        };
        let mut ready = Vec::new();
        for replica in &workload.replicas {
            if !matches!(replica.state, State::Bound { .. }) {
                continue;
            }

            let Some(target) = serving_target(store, replica)? else {
                continue;
            };
            let instance = store.find_instance(target.instance)?;
            if let Some(node) = instance.worker {
                let Some(ingress) = nodes
                    .iter()
                    .find(|candidate| {
                        candidate.node == node && cluster::ingress::capable(&candidate.report)
                    })
                    .and_then(|candidate| candidate.report.ingress)
                else {
                    continue;
                };
                cluster::ingress::prepare(
                    &self.root,
                    workload.id,
                    &target,
                    node,
                    ingress,
                    &instance.spec.published_ports,
                )?;
            }

            ready.push(target);
        }
        Ok(ready)
    }

    fn ensure_publisher(&mut self, workload: WorkloadId) -> Result<()> {
        let running = read_snapshot(&self.root, workload)?
            .as_ref()
            .map(alive)
            .transpose()?
            .unwrap_or(false);
        if running
            || self
                .retries
                .get(&workload)
                .is_some_and(|last| last.elapsed() < RETRY_INTERVAL)
        {
            return Ok(());
        }

        self.children.push(
            Invocation::new(&self.root, Task::PublishService { workload })
                .command(&self.cell)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?,
        );
        self.retries.insert(workload, Instant::now());
        Ok(())
    }
}

fn write_config(dir: &Path, workload: &Workload, revision: &Revision) -> Result<Config> {
    let config = Config {
        version: versions::STATE_RECORD,
        workload: workload.id,
        ports: revision.spec.launch.published_ports.clone(),
        http: revision.spec.http.clone(),
    };
    match host::read_json::<Config>(&dir.join("config.json")) {
        Ok(old)
            if old.version == versions::STATE_RECORD
                && old.workload == workload.id
                && old.http == config.http
                && PublishedPort::same_bindings(&old.ports, &config.ports) =>
        {
            Ok(config)
        }
        Ok(_) => Err(Error::internal(
            "publisher bindings differ from their immutable declaration",
        )),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            host::atomic_json(&dir.join("config.json"), &config)?;
            Ok(config)
        }
        Err(e) => Err(e.into()),
    }
}

fn write_http_policy(dir: &Path, store: &ControllerStore, workload: &Workload) -> Result<()> {
    let control = store.get_autoscale(workload.id)?;
    let policy = http::Policy {
        generation: control.as_ref().map_or(0, |control| control.generation),
        accepting: workload.desired_replicas > 0
            || control
                .as_ref()
                .is_some_and(|control| control.mode.is_active()),
    };
    let path = dir.join("http-policy.json");
    let current = host::read_json_optional::<http::Policy>(&path)?;
    if current.as_ref() != Some(&policy) {
        host::atomic_json(&path, &policy)?;
    }
    Ok(())
}

fn serving_target(store: &ControllerStore, replica: &Replica) -> Result<Option<PublicationTarget>> {
    Ok(store
        .get_creation(replica.run_request)?
        .and_then(|creation| {
            let instance = creation.instance;
            instance.serves_traffic().then_some(PublicationTarget {
                revision: replica.revision,
                instance: instance.id,
                attempt: instance.attempt,
            })
        }))
}

fn endpoint(
    root: &Path,
    id: WorkloadId,
    config: &Config,
    target: &PublicationTarget,
) -> Result<Endpoint> {
    use rusqlite::OptionalExtension;
    let connection = rusqlite::Connection::open_with_flags(
        root.controller_db(),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    connection.busy_timeout(READ_BUSY_TIMEOUT)?;
    let record: Option<String> = connection
        .query_row(
            "SELECT i.record FROM workload_launches l JOIN instances i ON
        i.creation_request=l.request WHERE l.workload=?1 AND l.revision=?2 AND
        i.id=?3 AND json_extract(i.record,'$.attempt')=?4",
            rusqlite::params![
                id.to_string(),
                target.revision.to_string(),
                target.instance.to_string(),
                target.attempt.to_string()
            ],
            |row| row.get(0),
        )
        .optional()?;
    let instance: Instance = serde_json::from_str(&record.ok_or_else(|| {
        Error::internal("service target revision or attempt does not match its owned launch")
    })?)?;
    if let Some(node) = instance.worker {
        if instance.publisher != Some(id)
            || config.ports.len() != instance.spec.published_ports.len()
            || config.ports.iter().any(|binding| {
                !instance.spec.published_ports.iter().any(|port| {
                    port.bind_address == binding.bind_address && port.host_port == binding.host_port
                })
            })
        {
            return Err(Error::internal(
                "remote service route differs from its declared bindings",
            ));
        }
        return Ok(Endpoint {
            upstream: Upstream::Remote(Remote::create(root, id, target, node)?),
            attempt: target.attempt,
            ports: instance.spec.published_ports,
        });
    }

    let backend: SupervisorConfig = host::read_json(&root.attempt(target.attempt).supervisor())?;
    if backend.publisher != Some(id)
        || backend.instance != target.instance
        || backend.attempt != target.attempt
        || !matches!(backend.purpose, Purpose::Application)
        || config.ports.iter().any(|binding| {
            !backend.spec.published_ports.iter().any(|port| {
                port.bind_address == binding.bind_address && port.host_port == binding.host_port
            })
        })
        || backend.spec.published_ports.len() != config.ports.len()
    {
        return Err(Error::internal(
            "service route does not identify an owned application and its declared bindings",
        ));
    }
    // Verify the immutable launch and current attempt even while the controller is down.
    Ok(Endpoint {
        upstream: Upstream::Local(Channel::of(root, &backend.launch())),
        attempt: target.attempt,
        ports: backend.spec.published_ports,
    })
}

enum Ports {
    Tcp(TcpPorts),
    Http(HttpPorts),
}

impl Ports {
    fn bind(config: &Config, routing: Routing) -> Result<Self> {
        if let Some(limits) = &config.http {
            return Ok(Self::Http(HttpPorts::bind(&config.ports, limits, routing)?));
        }

        let mut ports = TcpPorts::bind(&config.ports)?;
        ports.start_routed(routing)?;
        Ok(Self::Tcp(ports))
    }

    fn sample(
        &mut self,
        policy_path: &Path,
    ) -> Result<(
        BTreeMap<crate::domain::AttemptId, u32>,
        Option<HttpInspection>,
    )> {
        match self {
            Self::Tcp(ports) => {
                ports.check()?;
                Ok((ports.connections(), None))
            }
            Self::Http(ports) => {
                ports.check()?;
                ports.policy(&host::read_json(policy_path)?);
                let sample = ports.snapshot();
                Ok((sample.active.clone(), Some(sample)))
            }
        }
    }
}

const PUBLISHER_TICK: Duration = Duration::from_millis(25);

const PUBLISHER_REFRESH: Duration = Duration::from_secs(1);

pub fn serve_publisher(root: &Path, id: WorkloadId) -> Result<()> {
    let root = fs::canonicalize(root)?;
    let dir = directory(&root, id);
    host::private_directory(&dir)?;
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(dir.join("serve.lock"))?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(()),
        Err(TryLockError::Error(e)) => return Err(e.into()),
    }

    let config: Config = host::read_json(&dir.join("config.json"))?;
    if config.version != versions::STATE_RECORD || config.workload != id {
        return Err(Error::internal(
            "publisher config identity or version mismatch",
        ));
    }

    PublishedPort::validate_all(&config.ports)?;
    host::detach_supervisor_session()?;
    fault::point(&root, "publisher_claimed", id)?;
    let snapshot = Snapshot {
        http: None,
        metrics: None,
        version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: host::boot_id()?,
        process: host::process_identity(std::process::id())?,
        generation: 0,
        bound: false,
        targets: Vec::new(),
        connections: BTreeMap::new(),
        error: None,
    };
    host::atomic_json(&dir.join("status.json"), &snapshot)?;
    let mut publisher = Publisher {
        root,
        dir,
        config,
        snapshot,
        routing: Routing::default(),
        ports: None,
        last_bind: None,
        last_sample: Instant::now(),
        last_resolution: Instant::now(),
        route: None,
        applied: false,
        remote_routes: false,
    };
    while !publisher.dir.join("stop.json").exists() {
        publisher.tick()?;
        thread::sleep(PUBLISHER_TICK);
    }

    fault::point(&publisher.root, "publisher_stopping", id)?;
    publisher.stop()?;
    drop(lock);
    Ok(())
}

struct Publisher {
    root: PathBuf,
    dir: PathBuf,
    config: Config,
    snapshot: Snapshot,
    routing: Routing,
    ports: Option<Ports>,
    last_bind: Option<Instant>,
    last_sample: Instant,
    last_resolution: Instant,
    route: Option<Route>,
    applied: bool,
    remote_routes: bool,
}

impl Publisher {
    fn tick(&mut self) -> Result<()> {
        let previous = self.snapshot.clone();
        self.bind();
        match Route::read(&self.dir.join("route.json")) {
            Ok(desired) if desired.follows(self.route.as_ref()) => self.follow(desired),
            _ => self.reject("publisher route is invalid or moved backwards".into()),
        }

        self.sample(&previous)?;
        if self.snapshot != previous {
            host::atomic_json(&self.dir.join("status.json"), &self.snapshot)?;
        }
        Ok(())
    }

    fn bind(&mut self) {
        if self.ports.is_some()
            || self
                .last_bind
                .is_some_and(|last| last.elapsed() < PUBLISHER_REFRESH)
        {
            return;
        }

        self.last_bind = Some(Instant::now());
        match Ports::bind(&self.config, self.routing.clone()) {
            Ok(ports) => {
                self.ports = Some(ports);
                self.snapshot.bound = true;
                self.snapshot.error = None;
            }
            Err(e) => self.snapshot.error = Some(reason::of(&e)),
        }
    }

    fn follow(&mut self, desired: Route) {
        if self.route.as_ref() == Some(&desired)
            && self.applied
            && !(self.remote_routes && self.last_resolution.elapsed() >= PUBLISHER_REFRESH)
        {
            return;
        }

        self.last_resolution = Instant::now();
        // Reserve the generation before validating membership or resolving backends.
        self.route = Some(desired.clone());
        match self.resolve(&desired) {
            Ok(target) => {
                self.remote_routes = target.has_remote();
                self.routing.replace(target);
                self.snapshot.generation = desired.generation;
                self.snapshot.targets = desired.targets;
                if self.snapshot.bound {
                    self.snapshot.error = None;
                }

                self.applied = true;
            }
            Err(e) => self.reject(reason::of(&e)),
        }
    }

    fn resolve(&self, desired: &Route) -> Result<Backends> {
        if !desired.valid() {
            return Err(Error::internal(
                "publisher route set has duplicate identities or exceeds its target limit",
            ));
        }

        desired
            .targets
            .iter()
            .map(|target| endpoint(&self.root, self.config.workload, &self.config, target))
            .collect::<Result<Vec<_>>>()
            .and_then(Backends::create)
    }

    fn reject(&mut self, error: String) {
        self.routing.clear();
        self.snapshot.targets.clear();
        self.snapshot.error = Some(error);
        self.applied = false;
    }

    fn sample(&mut self, previous: &Snapshot) -> Result<()> {
        let Some(ports) = self.ports.as_mut() else {
            return Ok(());
        };
        let (connections, http) = ports.sample(&self.dir.join("http-policy.json"))?;
        if http != self.snapshot.http
            || connections != self.snapshot.connections
            || self.snapshot.generation != previous.generation
            || self.snapshot.metrics.is_none()
            || self.last_sample.elapsed() >= PUBLISHER_REFRESH
        {
            self.snapshot.http = http;
            self.snapshot.connections = connections;
            self.snapshot.metrics = Some(wire::ConnectionMetrics {
                version: versions::STATE_RECORD,
                collected_at: host::boot_time()?,
            });
            self.last_sample = Instant::now();
        }
        Ok(())
    }

    fn stop(mut self) -> Result<()> {
        drop(self.ports.take());
        self.snapshot.http = None;
        self.snapshot.bound = false;
        self.snapshot.targets.clear();
        self.snapshot.connections.clear();
        self.snapshot.metrics = None;
        self.snapshot.error = None;
        host::atomic_json(&self.dir.join("status.json"), &self.snapshot)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
