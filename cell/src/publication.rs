//! Stable declared-service listeners, independent of controller and VM lifetimes.

use crate::versions;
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

use crate::{
    domain::{DesiredState, InstanceId, ObservedState, WorkloadId},
    host,
    network::{Backends, Destination, Endpoint, Publications, Routing},
    ports::PublishedPort,
    store::ControllerStore,
    supervisor::{self, SupervisorConfig},
    workload::{Lifecycle, Publication, PublicationTarget, State, Workload},
};

mod http;
pub(crate) mod wire;
use wire::{Route, Snapshot};

pub(crate) struct ConnectionSample {
    pub http: Option<crate::workload::HttpInspection>,
    pub process: crate::domain::ProcessIdentity,
    pub route_generation: u64,
    pub targets: Vec<PublicationTarget>,
    pub connections: BTreeMap<crate::domain::AttemptId, u32>,
    pub collected_at: crate::restart::BootTime,
}

/// Read a complete sample only from the live owner of the currently requested route.
pub(crate) fn connection_sample(
    root: &Path,
    id: WorkloadId,
    minimum: &crate::restart::BootTime,
    now: &crate::restart::BootTime,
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
        || now.millis.saturating_sub(metrics.collected_at.millis)
            > crate::autoscale::SAMPLE_MAX_AGE_MS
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
    crate::cluster::proxy::routes::merge(root, id, &mut publication)?;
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
    Ok(local_stopped(root, id)? && crate::cluster::proxy::routes::stopped(root, id)?)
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
        revision: &crate::workload::Revision,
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
            crate::cluster::ingress::retain(&self.root, workload.id, &[])?;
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
                    || control.as_ref().is_some_and(|control| {
                        matches!(control.mode, crate::autoscale::Mode::Active)
                    }),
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
        let nodes = if matches!(
            revision.spec.placement,
            crate::workload::Placement::Cluster { .. }
        ) {
            crate::cluster::placement_candidates(&self.root, &Default::default())?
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
                            candidate.node == node
                                && crate::cluster::ingress::capable(&candidate.report)
                        })
                        .and_then(|candidate| candidate.report.ingress)
                    else {
                        continue;
                    };
                    crate::cluster::ingress::prepare(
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
        crate::cluster::ingress::retain(&self.root, workload.id, &ready)?;
        Ok(())
    }
}

fn endpoint(
    root: &Path,
    id: WorkloadId,
    config: &Config,
    target: &PublicationTarget,
    client: &Arc<crate::cluster::ingress::Client>,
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
    let record: Option<String> = connection.query_row("SELECT i.record FROM workload_launches l JOIN instances i ON i.creation_request=l.request WHERE l.workload=?1 AND l.revision=?2 AND i.id=?3 AND json_extract(i.record,'$.attempt')=?4",
        rusqlite::params![id.to_string(),target.revision.to_string(),target.instance.to_string(),target.attempt.to_string()],|row|row.get(0)).optional().map_err(io::Error::other)?;
    let instance: crate::domain::Instance = serde_json::from_str(&record.ok_or_else(|| {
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
        Option<crate::workload::HttpInspection>,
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
    crate::fault::checkpoint(&root, "publisher_claimed", id)?;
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
    let client = crate::cluster::ingress::Client::new()?;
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
                            .and_then(Backends::new)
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
    crate::fault::checkpoint(&root, "publisher_stopping", id)?;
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
mod tests {
    use super::*;
    use crate::domain::{AttemptId, InstanceId, RevisionId};

    fn target() -> PublicationTarget {
        PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: AttemptId::new(),
        }
    }

    #[test]
    fn route_generations_reject_backwards_and_same_generation_target_changes() {
        let current = Route {
            version: versions::STATE,
            generation: 4,
            targets: vec![target()],
        };
        assert!(current.follows(Some(&current)));
        assert!(
            !Route {
                generation: 3,
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            Route {
                generation: 5,
                targets: Vec::new(),
                ..current.clone()
            }
            .follows(Some(&current))
        );
        assert!(
            !Route {
                version: versions::STATE + 1,
                generation: 5,
                ..current.clone()
            }
            .follows(Some(&current))
        );
    }

    /// Publish `targets` as the next route, as the leader's store does.
    fn desired_route(
        root: &Path,
        id: WorkloadId,
        targets: Vec<PublicationTarget>,
    ) -> io::Result<()> {
        let old = Route::read(&directory(root, id).join("route.json")).ok();
        if old.as_ref().is_some_and(|old| old.targets == targets) {
            return Ok(());
        }
        let route = Route {
            version: versions::STATE,
            generation: old.map_or(0, |old| old.generation + 1),
            targets,
        };
        mirror(root, id, &route)
    }

    #[test]
    fn test_connection_samples_require_fresh_complete_current_route_accounting() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let id = WorkloadId::new();
        supervisor::private_directory(&directory(root.path(), id))?;
        desired_route(root.path(), id, vec![target()])?;
        let route = Route::read(&directory(root.path(), id).join("route.json"))?;
        let now = crate::restart::BootTime {
            boot_id: host::boot_id()?,
            millis: 1_000,
        };
        let mut snapshot = Snapshot {
            http: None,
            metrics: Some(wire::ConnectionMetrics {
                version: versions::STATE,
                collected_at: now.clone(),
            }),
            version: versions::STATE,
            workload: id,
            host_boot_id: now.boot_id.clone(),
            process: host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: true,
            targets: route.targets,
            connections: BTreeMap::new(),
            error: None,
        };
        let path = directory(root.path(), id).join("status.json");
        host::atomic_json(&path, &snapshot)?;
        assert!(
            connection_sample(root.path(), id, &now, &now)?
                .connections
                .is_empty()
        );
        assert!(
            connection_sample(
                root.path(),
                id,
                &now,
                &now.after(crate::autoscale::SAMPLE_MAX_AGE_MS + 1)
            )
            .is_err()
        );
        snapshot.metrics = None;
        host::atomic_json(&path, &snapshot)?;
        assert!(connection_sample(root.path(), id, &now, &now).is_err());
        snapshot.metrics = Some(wire::ConnectionMetrics {
            version: versions::STATE,
            collected_at: now.clone(),
        });
        host::atomic_json(&path, &snapshot)?;
        desired_route(root.path(), id, Vec::new())?;
        assert!(connection_sample(root.path(), id, &now, &now).is_err());
        Ok(())
    }

    #[test]
    fn acknowledgement_requires_current_generation_complete_membership_and_no_error()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let id = WorkloadId::new();
        supervisor::private_directory(&directory(root.path(), id))?;
        desired_route(root.path(), id, vec![target(), target()])?;
        let route = Route::read(&directory(root.path(), id).join("route.json"))?;
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            version: versions::STATE,
            workload: id,
            host_boot_id: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: true,
            targets: route.targets.clone(),
            connections: BTreeMap::new(),
            error: None,
        };
        let path = directory(root.path(), id).join("status.json");
        host::atomic_json(&path, &snapshot)?;
        assert!(acknowledged(root.path(), id)?.is_some());
        host::atomic_json(
            &path,
            &Snapshot {
                targets: vec![snapshot.targets[0].clone()],
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(root.path(), id)?.is_none());
        host::atomic_json(
            &path,
            &Snapshot {
                generation: snapshot.generation + 1,
                ..snapshot.clone()
            },
        )?;
        assert!(acknowledged(root.path(), id)?.is_none());
        host::atomic_json(
            &path,
            &Snapshot {
                error: Some("route resolution failed".into()),
                ..snapshot
            },
        )?;
        assert!(acknowledged(root.path(), id)?.is_none());
        Ok(())
    }

    #[test]
    fn withdrawal_can_acknowledge_an_unbound_recovering_publisher() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let id = WorkloadId::new();
        let removed = target();
        supervisor::private_directory(&directory(root.path(), id))?;
        desired_route(root.path(), id, Vec::new())?;
        let route = Route::read(&directory(root.path(), id).join("route.json"))?;
        let path = directory(root.path(), id).join("status.json");
        let snapshot = Snapshot {
            http: None,
            metrics: None,
            version: versions::STATE,
            workload: id,
            host_boot_id: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
            generation: route.generation,
            bound: false,
            targets: Vec::new(),
            connections: BTreeMap::from([(removed.attempt, 2)]),
            error: Some("listener bind failed".into()),
        };
        host::atomic_json(&path, &snapshot)?;
        assert_eq!(
            withdrawn(root.path(), id, &[removed.instance])?
                .ok_or_else(|| io::Error::other("missing withdrawal"))?
                .connections
                .get(&removed.attempt),
            Some(&2)
        );
        assert!(acknowledged(root.path(), id)?.is_none());
        desired_route(root.path(), id, vec![removed.clone()])?;
        assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
        Ok(())
    }

    #[test]
    fn dead_publisher_withdrawal_requires_a_safe_route_and_no_unpublished_owner() -> io::Result<()>
    {
        let root = tempfile::tempdir()?;
        let id = WorkloadId::new();
        let removed = target();
        supervisor::private_directory(&directory(root.path(), id))?;
        desired_route(root.path(), id, vec![removed.clone()])?;
        assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
        desired_route(root.path(), id, Vec::new())?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(directory(root.path(), id).join("serve.lock"))?;
        lock.lock()?;
        assert!(withdrawn(root.path(), id, &[removed.instance])?.is_none());
        drop(lock);
        assert!(withdrawn(root.path(), id, &[removed.instance])?.is_some());
        Ok(())
    }

    #[test]
    fn unpublished_bootstrap_lock_prevents_premature_removal() -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let id = WorkloadId::new();
        supervisor::private_directory(&directory(root.path(), id))?;
        let path = directory(root.path(), id).join("serve.lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        lock.lock()?;
        assert!(!stopped(root.path(), id)?);
        drop(lock);
        assert!(stopped(root.path(), id)?);
        Ok(())
    }
}
