use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use capsid_host::{PublisherDir, StateLayout};
use capsid_model::{
    AttemptId, Instance, PublishedPort, WorkloadId,
    publication::{HttpInspection, PublicationTarget, Route},
    versions,
};
use capsid_protocol::reason;
use capsid_vmm::{Channel, Purpose};
use rusqlite::OptionalExtension;

use super::{
    http::HttpPorts,
    routing::{Backends, Endpoint, RemoteConnector, Routing, Upstream},
    state::Config,
    tcp::TcpPorts,
    wire::{self, ConnectionMetrics, Snapshot},
};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_attempt::SupervisorConfig;

const READ_BUSY_TIMEOUT: Duration = Duration::from_millis(50);

const PUBLISHER_TICK: Duration = Duration::from_millis(25);

const PUBLISHER_REFRESH: Duration = Duration::from_secs(1);

// Serves one workload's published ports until `stop.json` appears. `remotes`
// opens the routes to attempts on other workers.
pub(crate) fn serve_publisher(
    root: &Path,
    id: WorkloadId,
    remotes: &dyn RemoteConnector,
) -> Result<()> {
    let root = fs::canonicalize(root)?;
    let dir = root.publisher(id);
    capsid_host::private_directory(&dir)?;
    let Some(lock) = capsid_host::try_lock_file(&dir.lock())? else {
        return Ok(());
    };

    let config: Config = capsid_host::read_json(&dir.config())?;
    if config.version != versions::STATE_RECORD || config.workload != id {
        return Err(Error::internal(
            "publisher config identity or version mismatch",
        ));
    }

    PublishedPort::validate_all(&config.ports)?;
    capsid_host::detach_supervisor_session()?;
    fault::point(&root, "publisher_claimed", id)?;
    let snapshot = Snapshot {
        http: None,
        metrics: None,
        version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(std::process::id())?,
        generation: 0,
        bound: false,
        targets: Vec::new(),
        connections: BTreeMap::new(),
        error: None,
    };
    capsid_host::atomic_json(&dir.status(), &snapshot)?;
    let mut publisher = Publisher {
        root,
        dir,
        config,
        remotes,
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
    while !publisher.dir.stop().exists() {
        publisher.tick()?;
        thread::sleep(PUBLISHER_TICK);
    }

    fault::point(&publisher.root, "publisher_stopping", id)?;
    publisher.stop()?;
    drop(lock);
    Ok(())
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
    ) -> Result<(BTreeMap<AttemptId, u32>, Option<HttpInspection>)> {
        match self {
            Self::Tcp(ports) => {
                ports.check()?;
                Ok((ports.connections(), None))
            }
            Self::Http(ports) => {
                ports.check()?;
                ports.policy(&capsid_host::read_json(policy_path)?);
                let sample = ports.snapshot();
                Ok((sample.active.clone(), Some(sample)))
            }
        }
    }
}

struct Publisher<'a> {
    root: PathBuf,
    dir: PublisherDir,
    config: Config,
    remotes: &'a dyn RemoteConnector,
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

impl Publisher<'_> {
    fn tick(&mut self) -> Result<()> {
        let previous = self.snapshot.clone();
        self.bind();
        match wire::load_route(&self.dir.route()) {
            Ok(desired) if desired.follows(self.route.as_ref()) => self.follow(desired),
            _ => self.reject("publisher route is invalid or moved backwards".into()),
        }

        self.sample(&previous)?;
        if self.snapshot != previous {
            capsid_host::atomic_json(&self.dir.status(), &self.snapshot)?;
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
            .map(|target| self.endpoint(target))
            .collect::<Result<Vec<_>>>()
            .and_then(Backends::create)
    }

    fn endpoint(&self, target: &PublicationTarget) -> Result<Endpoint> {
        let id = self.config.workload;
        let instance = owned_launch(&self.root, id, target)?;
        if let Some(node) = instance.worker {
            if instance.publisher != Some(id)
                || !declares(&instance.spec.published_ports, &self.config.ports)
            {
                return Err(Error::internal(
                    "remote service route differs from its declared bindings",
                ));
            }
            return Ok(Endpoint {
                upstream: Upstream::Remote(self.remotes.open(&self.root, id, target, node)?),
                attempt: target.attempt,
                ports: instance.spec.published_ports,
            });
        }

        // Verify the immutable launch and current attempt even while the controller is down.
        let backend: SupervisorConfig =
            capsid_host::read_json(&self.root.attempt(target.attempt).supervisor())?;
        if backend.publisher != Some(id)
            || backend.instance != target.instance
            || backend.attempt != target.attempt
            || !matches!(backend.purpose, Purpose::Application)
            || !declares(&backend.spec.published_ports, &self.config.ports)
        {
            return Err(Error::internal(
                "service route does not identify an owned application and its declared bindings",
            ));
        }
        Ok(Endpoint {
            upstream: Upstream::Local(Channel::of(&self.root, &backend.launch())),
            attempt: target.attempt,
            ports: backend.spec.published_ports,
        })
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
        let (connections, http) = ports.sample(&self.dir.http_policy())?;
        if http != self.snapshot.http
            || connections != self.snapshot.connections
            || self.snapshot.generation != previous.generation
            || self.snapshot.metrics.is_none()
            || self.last_sample.elapsed() >= PUBLISHER_REFRESH
        {
            self.snapshot.http = http;
            self.snapshot.connections = connections;
            self.snapshot.metrics = Some(ConnectionMetrics {
                version: versions::STATE_RECORD,
                collected_at: capsid_host::boot_time()?,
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
        capsid_host::atomic_json(&self.dir.status(), &self.snapshot)?;
        Ok(())
    }
}

// Reads the instance launched for `target` straight from the controller
// database, so the publisher keeps routing while the controller is down.
fn owned_launch(root: &Path, id: WorkloadId, target: &PublicationTarget) -> Result<Instance> {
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
    Ok(serde_json::from_str(&record.ok_or_else(|| {
        Error::internal("service target revision or attempt does not match its owned launch")
    })?)?)
}

// Whether `declared` holds exactly the publisher's bindings.
fn declares(declared: &[PublishedPort], bindings: &[PublishedPort]) -> bool {
    declared.len() == bindings.len()
        && bindings.iter().all(|binding| {
            declared.iter().any(|port| {
                port.bind_address == binding.bind_address && port.host_port == binding.host_port
            })
        })
}
