//! Stable declared-service listeners, independent of controller and VM lifetimes.

use crate::{
    autoscale::{Mode, SAMPLE_MAX_AGE_MS},
    cluster::{self, ingress::Client, proxy::routes},
    domain::{DesiredState, Instance, InstanceId, ObservedState, ProcessIdentity, WorkloadId},
    fault, host,
    network::{Backends, Destination, Endpoint, Publications, Routing},
    ports::PublishedPort,
    restart::BootTime,
    store::ControllerStore,
    supervisor::{self, SupervisorConfig},
    versions,
    workload::{
        HttpInspection, Lifecycle, Placement, Publication, PublicationTarget, Revision, State,
        Workload,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, OpenOptions, TryLockError},
    io,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Arc, RwLock},
    thread,
    time::{Duration, Instant},
};

mod http;
pub(crate) mod wire;
use wire::{Route, Snapshot};

pub(crate) struct ConnectionSample {
    pub http: Option<HttpInspection>,
    pub process: ProcessIdentity,
    pub route_generation: u64,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<crate::domain::AttemptId, u32>,
    pub collected_at: BootTime,
}

/// Read a complete sample only from the live owner of the currently requested route.
pub(crate) fn connection_sample(
    root: &Path,
    id: WorkloadId,
    minimum: &BootTime,
    now: &BootTime,
) -> io::Result<ConnectionSample> {
    let snapshot = read_snapshot(root, id)?
        .ok_or_else(|| io::Error::other("publication sample is missing"))?;
    if !alive(&snapshot)? || !snapshot.bound || snapshot.error.is_some() {
        return Err(io::Error::other(
            "publication owner is unavailable or has an error",
        ));
    }
    let metrics = snapshot
        .metrics
        .ok_or_else(|| io::Error::other("publisher does not supply complete connection samples"))?;
    if metrics.version != versions::STATE
        || !metrics.collected_at.reached_by(now)
        || !minimum.reached_by(&metrics.collected_at)
        || now.millis.saturating_sub(metrics.collected_at.millis) > SAMPLE_MAX_AGE_MS
    {
        return Err(io::Error::other(
            "publication sample is stale or precedes this observer",
        ));
    }
    let route = Route::read(&directory(root, id).join("route.json"))?;
    if !route.valid()
        || route.generation != snapshot.generation
        || route.targets != snapshot.targets
    {
        return Err(io::Error::other(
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

/// Conservative host memory reservation for one service publisher.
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

fn read_snapshot(root: &Path, id: WorkloadId) -> io::Result<Option<Snapshot>> {
    match Snapshot::read(&directory(root, id).join("status.json"), id) {
        Ok(value) => Ok(Some(value)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn alive(snapshot: &Snapshot) -> io::Result<bool> {
    Ok(snapshot.host_boot_id == host::boot_id()? && host::process_is_live(&snapshot.process)?)
}

/// Inspect listener ownership without interpreting a stale PID as a live process.
pub(crate) fn inspect(root: &Path, id: WorkloadId) -> io::Result<Publication> {
    let mut publication = local_inspect(root, id)?;
    routes::merge(root, id, &mut publication)?;
    Ok(publication)
}

fn local_inspect(root: &Path, id: WorkloadId) -> io::Result<Publication> {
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

/// Prove the publisher no longer owns any listener, including an unpublished spawn.
pub(crate) fn stopped(root: &Path, id: WorkloadId) -> io::Result<bool> {
    Ok(local_stopped(root, id)? && routes::stopped(root, id)?)
}

fn local_stopped(root: &Path, id: WorkloadId) -> io::Result<bool> {
    if read_snapshot(root, id)?
        .as_ref()
        .map(alive)
        .transpose()?
        .unwrap_or(false)
    {
        return Ok(false);
    }
    let path = directory(root, id).join("serve.lock");
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
    {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(true),
        Err(e) => return Err(e),
    };
    match file.try_lock() {
        Ok(()) => {
            file.unlock()?;
            Ok(true)
        }
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

/// Mirror the replicated route for this host's publisher process to load.
fn mirror(root: &Path, id: WorkloadId, route: &Route) -> io::Result<()> {
    let path = directory(root, id).join("route.json");
    match Route::read(&path) {
        Ok(old) if old == *route => Ok(()),
        Ok(_) => route.write(&path),
        Err(e) if e.kind() == io::ErrorKind::NotFound => route.write(&path),
        Err(e) => Err(e),
    }
}

/// Acknowledgement must name the current generation and its entire target set.
pub(crate) fn acknowledged(root: &Path, id: WorkloadId) -> io::Result<Option<Publication>> {
    let route = match Route::read(&directory(root, id).join("route.json")) {
        Ok(route) => route,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let publication = inspect(root, id)?;
    Ok((publication.bound
        && publication.error.is_none()
        && publication.generation == Some(route.generation)
        && publication.targets == route.targets)
        .then_some(publication))
}

/// Retirement needs a fenced withdrawal even when a recovering listener cannot bind.
pub(crate) fn withdrawn(
    root: &Path,
    id: WorkloadId,
    instances: &[InstanceId],
) -> io::Result<Option<Publication>> {
    let route = match Route::read(&directory(root, id).join("route.json")) {
        Ok(route) => route,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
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

/// Controller-owned bootstrap handles; established publishers survive this owner.
pub(crate) struct Jobs {
    root: PathBuf,
    cell: PathBuf,
    children: Vec<Child>,
    retries: HashMap<WorkloadId, Instant>,
}

impl Jobs {
    pub fn open(root: &Path, cell: PathBuf) -> io::Result<Self> {
        supervisor::private_directory(&root.join("publishers"))?;
        Ok(Self {
            root: root.into(),
            cell,
            children: Vec::new(),
            retries: HashMap::new(),
        })
    }
    pub fn poll(&mut self, store: &mut ControllerStore) -> io::Result<()> {
        self.children
            .retain_mut(|child| !matches!(child.try_wait(), Ok(Some(_))));
        let workloads = store.workloads().map_err(io::Error::other)?;
        self.retries
            .retain(|id, _| workloads.iter().any(|w| w.id == *id));
        for workload in workloads {
            if !workload.managed_publications() {
                continue;
            }
            let revision = store
                .workload_revision(workload.revision)
                .map_err(io::Error::other)?;
            if revision.spec.publish.is_empty() {
                continue;
            }
            if let Err(error) = self.one(store, &workload, &revision) {
                eprintln!("service publisher {}: {error}", workload.id);
            }
        }
        Ok(())
    }
    /// Stop this host's publishers while another controller leads. They load
    /// routes only from this controller, which no longer advances them.
    pub fn withdraw(&mut self) -> io::Result<()> {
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
                    &serde_json::json!({"version":versions::STATE,"workload":id}),
                )?;
            }
        }
        Ok(())
    }
    fn one(
        &mut self,
        store: &mut ControllerStore,
        workload: &Workload,
        revision: &Revision,
    ) -> io::Result<()> {
        let dir = directory(&self.root, workload.id);
        supervisor::private_directory(&dir)?;
        if matches!(workload.state, Lifecycle::Deleting | Lifecycle::Removed) {
            if !dir.join("stop.json").exists() {
                host::atomic_json(
                    &dir.join("stop.json"),
                    &serde_json::json!({"version":versions::STATE,"workload":workload.id}),
                )?;
            }
            cluster::ingress::retain(&self.root, workload.id, &[])?;
            return Ok(());
        }
        // A publisher withdrawn while another controller led may serve again.
        if dir.join("stop.json").exists() && local_stopped(&self.root, workload.id)? {
            fs::remove_file(dir.join("stop.json"))?;
        }
        let config = Config {
            version: versions::STATE,
            workload: workload.id,
            ports: revision.spec.publish.clone(),
            http: revision.spec.http.clone(),
        };
        match host::read_json::<Config>(&dir.join("config.json")) {
            Ok(old)
                if old.version == versions::STATE
                    && old.workload == workload.id
                    && old.http == config.http
                    && crate::workload::same_bindings(&old.ports, &config.ports) => {}
            Ok(_) => {
                return Err(io::Error::other(
                    "publisher bindings differ from their immutable declaration",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                host::atomic_json(&dir.join("config.json"), &config)?
            }
            Err(e) => return Err(e),
        }
        if config.http.is_some() {
            let control = store.autoscale(workload.id).map_err(io::Error::other)?;
            let policy = http::Policy {
                generation: control.as_ref().map_or(0, |control| control.generation),
                accepting: workload.desired_replicas > 0
                    || control
                        .as_ref()
                        .is_some_and(|control| matches!(control.mode, Mode::Active)),
            };
            let path = dir.join("http-policy.json");
            let current = match host::read_json::<http::Policy>(&path) {
                Ok(policy) => Some(policy),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            if current.as_ref() != Some(&policy) {
                host::atomic_json(&path, &policy)?;
            }
        }
        let nodes = if matches!(revision.spec.placement, Placement::Cluster { .. }) {
            cluster::placement_candidates(&self.root, &Default::default())?
        } else {
            Vec::new()
        };
        let targets = workload
            .replicas
            .iter()
            .filter(|replica| matches!(replica.state, State::Bound { .. }))
            .map(|replica| -> io::Result<_> {
                Ok(store
                    .creation(replica.run_request)
                    .map_err(io::Error::other)?
                    .and_then(|creation| {
                        let instance = creation.instance;
                        let ready = matches!(
                            instance.observed,
                            ObservedState::Running {
                                application_ready: true,
                                ..
                            }
                        ) || (instance.spec.process.readiness.is_none()
                            && matches!(instance.observed, ObservedState::Running { .. }));
                        (instance.desired == DesiredState::Running && ready).then_some(
                            PublicationTarget {
                                revision: replica.revision,
                                instance: instance.id,
                                attempt: instance.attempt,
                            },
                        )
                    }))
            })
            .collect::<Vec<_>>();
        let mut ready = Vec::new();
        for target in targets {
            if let Some(target) = target? {
                let instance = store
                    .get(&target.instance.to_string())
                    .map_err(io::Error::other)?;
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
        }
        let running = read_snapshot(&self.root, workload.id)?
            .as_ref()
            .map(alive)
            .transpose()?
            .unwrap_or(false);
        if !running
            && self
                .retries
                .get(&workload.id)
                .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
        {
            self.children.push(
                Command::new(&self.cell)
                    .args(["internal", "publish-service"])
                    .arg("--state-dir")
                    .arg(&self.root)
                    .arg("--workload")
                    .arg(workload.id.to_string())
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()?,
            );
            self.retries.insert(workload.id, Instant::now());
        }
        let route = store
            .publish_route(workload.id, ready.clone())
            .map_err(io::Error::other)?;
        mirror(&self.root, workload.id, &route)?;
        cluster::ingress::retain(&self.root, workload.id, &ready)?;
        Ok(())
    }
}

fn endpoint(
    root: &Path,
    id: WorkloadId,
    config: &Config,
    target: &PublicationTarget,
    client: &Arc<Client>,
) -> io::Result<Endpoint> {
    use rusqlite::OptionalExtension;
    let connection = rusqlite::Connection::open_with_flags(
        root.join("controller.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .map_err(io::Error::other)?;
    connection
        .busy_timeout(Duration::from_millis(50))
        .map_err(io::Error::other)?;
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
        .optional()
        .map_err(io::Error::other)?;
    let instance: Instance = serde_json::from_str(&record.ok_or_else(|| {
        io::Error::other("service target revision or attempt does not match its owned launch")
    })?)
    .map_err(io::Error::other)?;
    if let Some(node) = instance.worker {
        if instance.publisher != Some(id)
            || config.ports.len() != instance.spec.published_ports.len()
            || config.ports.iter().any(|binding| {
                !instance.spec.published_ports.iter().any(|port| {
                    port.bind_address == binding.bind_address && port.host_port == binding.host_port
                })
            })
        {
            return Err(io::Error::other(
                "remote service route differs from its declared bindings",
            ));
        }
        return Ok(Endpoint {
            destination: Destination::Remote(client.endpoint(root, id, target, node)?),
            attempt: target.attempt,
            ports: instance.spec.published_ports,
        });
    }
    let backend: SupervisorConfig = host::read_json(
        &root
            .join("attempts")
            .join(target.attempt.to_string())
            .join("supervisor.json"),
    )?;
    if backend.publisher != Some(id)
        || backend.instance != target.instance
        || backend.attempt != target.attempt
        || !matches!(backend.purpose, supervisor::Purpose::Application)
        || config.ports.iter().any(|binding| {
            !backend.spec.published_ports.iter().any(|port| {
                port.bind_address == binding.bind_address && port.host_port == binding.host_port
            })
        })
        || backend.spec.published_ports.len() != config.ports.len()
    {
        return Err(io::Error::other(
            "service route does not identify an owned application and its declared bindings",
        ));
    }
    // Verify the immutable launch and current attempt even while the controller is down.
    Ok(Endpoint {
        destination: Destination::Local(supervisor::vm_root(root, &backend).join("vsock.sock")),
        attempt: target.attempt,
        ports: backend.spec.published_ports,
    })
}

enum Listeners {
    Tcp(Publications),
    Http(http::Publications),
}

impl Listeners {
    fn bind(config: &Config, routing: Routing) -> io::Result<Self> {
        if let Some(limits) = &config.http {
            return http::Publications::bind(&config.ports, limits, routing).map(Self::Http);
        }
        let mut ports = Publications::bind(&config.ports)?;
        ports.start_routed(routing)?;
        Ok(Self::Tcp(ports))
    }
    fn sample(
        &mut self,
        policy_path: &Path,
    ) -> io::Result<(
        BTreeMap<crate::domain::AttemptId, u32>,
        Option<HttpInspection>,
    )> {
        match self {
            Self::Tcp(ports) => {
                ports.check()?;
                Ok((ports.connections()?, None))
            }
            Self::Http(ports) => {
                ports.check()?;
                ports.policy(&host::read_json(policy_path)?)?;
                let sample = ports.snapshot()?;
                Ok((sample.active.clone(), Some(sample)))
            }
        }
    }
}

/// Run one independent publisher from host-owned typed configuration.
pub fn run(root: &Path, id: WorkloadId) -> io::Result<()> {
    let root = fs::canonicalize(root)?;
    let dir = directory(&root, id);
    supervisor::private_directory(&dir)?;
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
        Err(TryLockError::Error(e)) => return Err(e),
    }
    let config: Config = host::read_json(&dir.join("config.json"))?;
    if config.version != versions::STATE || config.workload != id {
        return Err(io::Error::other(
            "publisher config identity or version mismatch",
        ));
    }
    crate::ports::validate(&config.ports)?;
    host::detach_supervisor_session()?;
    fault::checkpoint(&root, "publisher_claimed", id)?;
    let mut snapshot = Snapshot {
        http: None,
        metrics: None,
        version: versions::STATE,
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
    let routing: Routing = Arc::new(RwLock::new(Backends::default()));
    let client = Client::create()?;
    let mut last_sample = Instant::now();
    let mut last_resolution = Instant::now();
    let mut publications = None;
    let mut last_bind = None;
    let mut route: Option<Route> = None;
    let mut applied = false;
    let mut remote_routes = false;
    loop {
        if dir.join("stop.json").exists() {
            break;
        }
        let previous = snapshot.clone();
        if publications.is_none()
            && last_bind.is_none_or(|last: Instant| last.elapsed() >= Duration::from_secs(1))
        {
            last_bind = Some(Instant::now());
            match Listeners::bind(&config, Arc::clone(&routing)) {
                Ok(ports) => {
                    publications = Some(ports);
                    snapshot.bound = true;
                    snapshot.error = None;
                }
                Err(e) => {
                    snapshot.error = Some(e.to_string().chars().take(8192).collect());
                }
            }
        }
        let desired = Route::read(&dir.join("route.json"));
        match desired {
            Ok(desired) if desired.follows(route.as_ref()) => {
                if route.as_ref() != Some(&desired)
                    || !applied
                    || remote_routes && last_resolution.elapsed() >= Duration::from_secs(1)
                {
                    last_resolution = Instant::now();
                    // Reserve the generation before validating membership or resolving backends.
                    route = Some(desired.clone());
                    let resolved = if !desired.valid() {
                        Err(io::Error::other(
                            "publisher route set has duplicate identities or exceeds its target limit",
                        ))
                    } else {
                        desired
                            .targets
                            .iter()
                            .map(|target| endpoint(&root, id, &config, target, &client))
                            .collect::<io::Result<Vec<_>>>()
                            .and_then(Backends::create)
                    };
                    match resolved {
                        Ok(target) => {
                            remote_routes = target.has_remote();
                            *routing
                                .write()
                                .map_err(|_| io::Error::other("routing state failed"))? = target;
                            snapshot.generation = desired.generation;
                            snapshot.targets = desired.targets.clone();
                            if snapshot.bound {
                                snapshot.error = None;
                            }
                            applied = true;
                        }
                        Err(e) => {
                            *routing
                                .write()
                                .map_err(|_| io::Error::other("routing state failed"))? =
                                Backends::default();
                            snapshot.targets.clear();
                            snapshot.error = Some(e.to_string().chars().take(8192).collect());
                            applied = false;
                        }
                    }
                }
            }
            _ => {
                *routing
                    .write()
                    .map_err(|_| io::Error::other("routing state failed"))? = Backends::default();
                snapshot.targets.clear();
                snapshot.error = Some("publisher route is invalid or moved backwards".into());
                applied = false;
            }
        }
        if let Some(ports) = publications.as_mut() {
            let (connections, http) = ports.sample(&dir.join("http-policy.json"))?;
            if http != snapshot.http
                || connections != snapshot.connections
                || snapshot.generation != previous.generation
                || snapshot.metrics.is_none()
                || last_sample.elapsed() >= Duration::from_secs(1)
            {
                snapshot.http = http;
                snapshot.connections = connections;
                snapshot.metrics = Some(wire::ConnectionMetrics {
                    version: versions::STATE,
                    collected_at: host::boot_time()?,
                });
                last_sample = Instant::now();
            }
        }
        if snapshot != previous {
            host::atomic_json(&dir.join("status.json"), &snapshot)?;
        }
        thread::sleep(Duration::from_millis(25));
    }
    fault::checkpoint(&root, "publisher_stopping", id)?;
    drop(publications);
    snapshot.http = None;
    snapshot.bound = false;
    snapshot.targets.clear();
    snapshot.connections.clear();
    snapshot.metrics = None;
    snapshot.error = None;
    host::atomic_json(&dir.join("status.json"), &snapshot)?;
    drop(lock);
    Ok(())
}

#[cfg(test)]
mod tests;
