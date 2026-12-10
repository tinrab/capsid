use std::{
    collections::BTreeMap,
    fs, process, thread,
    time::{Duration, Instant},
};

use capsid_attempt::local_channel;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{PublisherDir, StateRoot};
use capsid_model::{
    Instance, PublishedPort, WorkloadId,
    publication::{PublicationTarget, Route},
    time::UnixMillis,
    versions,
};
use capsid_protocol::reason;
use capsid_store::OfflineDatabase;

use crate::{
    ports::ServicePorts,
    record::{ConnectionMetrics, Snapshot},
    routing::{Backends, Endpoint, Routing, Upstream, WorkerConnector},
    state::{Config, PublisherState, load_route},
};

const READ_BUSY_TIMEOUT: Duration = Duration::from_millis(50);

const PUBLISHER_TICK: Duration = Duration::from_millis(25);

const PUBLISHER_REFRESH: Duration = Duration::from_secs(1);

// Serves one workload's published ports until `stop.json` appears. `workers`
// opens the routes to the attempts.
pub fn serve_publisher(
    root: &StateRoot,
    id: WorkloadId,
    workers: &dyn WorkerConnector,
) -> Result<()> {
    let root = StateRoot::new(fs::canonicalize(root)?);
    let dir = root.publisher(id);
    files::private_directory(&dir)?;
    let Some(lock) = capsid_host::try_lock_file(&dir.lock())? else {
        return Ok(());
    };

    let config: Config = capsid_host::read_record(&dir.config())?;
    if config.workload != id {
        return Err(Error::corrupt("publisher config names another workload"));
    }

    PublishedPort::validate_all(&config.ports)?;
    capsid_host::detach_supervisor_session()?;
    fault::point(&root, "publisher_claimed", id)?;
    let snapshot = Snapshot {
        http: None,
        metrics: None,
        schema_version: versions::STATE_RECORD,
        workload: id,
        host_boot_id: capsid_host::boot_id()?,
        process: capsid_host::process_identity(process::id())?,
        generation: 0,
        bound: false,
        targets: Vec::new(),
        admission: 0,
        waiting: 0,
        connections: BTreeMap::new(),
        error: None,
    };
    capsid_host::atomic_json(&dir.status(), &snapshot)?;
    let mut publisher = Publisher {
        root,
        dir,
        config,
        workers,
        snapshot,
        routing: Routing::default(),
        ports: None,
        last_bind: None,
        last_sample: Instant::now(),
        last_resolution: Instant::now(),
        route: None,
        applied: false,
    };
    while !publisher.dir.stop().try_exists()? {
        publisher.tick()?;
        thread::sleep(PUBLISHER_TICK);
    }

    fault::point(&publisher.root, "publisher_stopping", id)?;
    publisher.stop()?;
    drop(lock);
    Ok(())
}

struct Publisher<'a> {
    root: StateRoot,
    dir: PublisherDir,
    config: Config,
    workers: &'a dyn WorkerConnector,
    snapshot: Snapshot,
    routing: Routing,
    ports: Option<ServicePorts>,
    last_bind: Option<Instant>,
    last_sample: Instant,
    last_resolution: Instant,
    route: Option<Route>,
    applied: bool,
}

impl Publisher<'_> {
    fn tick(&mut self) -> Result<()> {
        let previous = self.snapshot.clone();
        self.bind();
        match load_route(&self.dir.route()) {
            Ok(desired) if desired.follows(self.route.as_ref()) => self.follow(desired),
            Ok(_) => self.reject("publisher route moved backwards".into()),
            Err(error) => self.reject(reason::of(&error)),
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
        let config = &self.config;
        let bound = ServicePorts::bind(
            &config.ports,
            config.http.as_ref(),
            &config.tcp,
            self.routing.clone(),
        );
        match bound {
            Ok(ports) => {
                self.ports = Some(ports);
                self.snapshot.bound = true;
                self.snapshot.error = None;
            }
            Err(error) => self.snapshot.error = Some(reason::of(&error)),
        }
    }

    fn follow(&mut self, desired: Route) {
        if self.route.as_ref() == Some(&desired)
            && self.applied
            && self.last_resolution.elapsed() < PUBLISHER_REFRESH
        {
            return;
        }

        self.last_resolution = Instant::now();
        // Reserve the generation before validating membership or resolving backends.
        self.route = Some(desired.clone());
        match self.resolve(&desired) {
            Ok(target) => {
                self.routing.replace(target);
                self.snapshot.generation = desired.generation;
                self.snapshot.targets = desired.targets;
                if self.snapshot.bound {
                    self.snapshot.error = None;
                }

                self.applied = true;
            }
            Err(error) => self.reject(reason::of(&error)),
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
            .and_then(|endpoints| Backends::create(endpoints, desired.split))
    }

    fn endpoint(&self, target: &PublicationTarget) -> Result<Endpoint> {
        let id = self.config.workload;
        let instance = owned_launch(&self.root, id, target)?;
        if instance.publisher != Some(id)
            || !PublishedPort::same_bindings(&self.config.ports, &instance.spec.published_ports)
        {
            return Err(Error::internal(
                "service route differs from its declared bindings",
            ));
        }

        // A guest on this host is reached without its worker, so its service
        // stays up while the daemon restarts.
        let upstream = if self
            .root
            .attempt(instance.attempt)
            .supervisor()
            .try_exists()?
        {
            Upstream::Guest(local_channel(&self.root, &instance)?)
        } else {
            Upstream::Worker(self.workers.open(&self.root, id, target, instance.worker)?)
        };
        Ok(Endpoint {
            upstream,
            attempt: target.attempt,
            revision: Some(target.revision),
            ports: instance.spec.published_ports,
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
        let admission = PublisherState::new(&self.root, self.config.workload).admission()?;
        ports.admit(&admission);
        let counts = ports.counts()?;
        if counts.http != self.snapshot.http
            || counts.waiting != self.snapshot.waiting
            || counts.active != self.snapshot.connections
            || admission.generation != self.snapshot.admission
            || self.snapshot.generation != previous.generation
            || self.snapshot.metrics.is_none()
            || self.last_sample.elapsed() >= PUBLISHER_REFRESH
        {
            self.snapshot.http = counts.http;
            self.snapshot.admission = admission.generation;
            self.snapshot.waiting = counts.waiting;
            self.snapshot.connections = counts.active;
            self.snapshot.metrics = Some(ConnectionMetrics {
                schema_version: versions::STATE_RECORD,
                collected_at: UnixMillis::now(),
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
        self.snapshot.waiting = 0;
        self.snapshot.connections.clear();
        self.snapshot.metrics = None;
        self.snapshot.error = None;
        capsid_host::atomic_json(&self.dir.status(), &self.snapshot)?;
        Ok(())
    }
}

// Reads the instance launched for `target` straight from the controller
// database, so the publisher keeps routing while the controller is down.
fn owned_launch(root: &StateRoot, id: WorkloadId, target: &PublicationTarget) -> Result<Instance> {
    let database = OfflineDatabase::open(&root.controller_db())?;
    database.connection().busy_timeout(READ_BUSY_TIMEOUT)?;
    database.owned_launch(id, target)?.ok_or_else(|| {
        Error::internal("service target revision or attempt does not match its owned launch")
    })
}
