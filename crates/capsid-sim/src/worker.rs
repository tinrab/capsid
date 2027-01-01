use std::{convert::Infallible, fs, mem, path::Path, pin::pin, sync::Arc, time::Duration};

use capsid_cluster::{Changes, InProcess, Service};
use capsid_core::{
    ErrorReport as _, IgnoreNotFound as _, diagnostic::Repeated, throttle::Every, units::MIB,
};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    Streams,
    faults::CallFaults,
    gateway::{self, Gateway},
    labels::NodeLabels,
};
use capsid_host::{StateRoot, boot_id, net::bind_owned_socket};
use capsid_ledger_storage::Ledgers;
use capsid_model::{
    ARCHITECTURE, AttemptId, DesiredState, Instance, InstanceId, NodeId, OPERATING_SYSTEM,
    ObservedState, Runtime, RuntimeMode,
    fault::{InstanceAction, InstanceFault},
    logs::RetainedLog,
    time::{BootId, UnixMillis},
    versions, volume,
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::node::{Capability, Capacity, Ingress, Report, Scheduling};
use capsid_protocol::ExitOutcome;
use capsid_worker_journal::WorkerJournal;
use tokio::{sync::Notify, time};

use crate::{
    links::Links,
    network::Calls,
    process::{Shared, State},
    sandbox::{Ending, Programs, Sandboxes},
};

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

// What changed here without a command is told this late.
const REPORT_INTERVAL: Duration = Duration::from_millis(50);

// How often the leader hears where the ledgers sequenced here stand.
const LEDGERS_INTERVAL: Duration = Duration::from_millis(500);

const RETRY_INTERVAL: Duration = Duration::from_millis(100);

// More than any test asks of one worker, so that placement never waits.
const CPUS: usize = 256;

const MEMORY_BYTES: u64 = 1 << 40;

const OVERHEAD_MIB: u64 = 128;

// A worker as the leader sees it, whose sandboxes are only sockets.
pub(crate) struct Worker {
    root: StateRoot,

    boot: BootId,

    node: NodeId,

    leader: Arc<InProcess>,

    ledgers: Ledgers,

    gateway: Arc<Gateway>,

    faults: CallFaults,

    labels: NodeLabels,

    // None if the sandboxes are only sockets.
    programs: Option<Shared>,

    changed: Notify,
}

impl Worker {
    pub(crate) async fn join(
        cluster: &Service,
        root: StateRoot,
        links: &Links,
        programs: Option<Shared>,
    ) -> Result<Self> {
        let leader = Arc::new(cluster.join_in_process(&root).await?);
        let node = leader.node();
        let link = links.from(node);
        let ledgers = Ledgers::open(
            root.clone(),
            Arc::new(link.clone()),
            Arc::new(link.clone()),
            Arc::<InProcess>::clone(&leader),
        )?;
        links.add(node, ledgers.clone());
        let (faults, labels) = (CallFaults::default(), NodeLabels::default());
        let gateway = Gateway::new(
            root.clone(),
            Arc::<InProcess>::clone(&leader),
            Streams::default(),
            Shards::new(root.clone(), Arc::new(link.clone())),
            gateway::Shared {
                owners: Arc::new(link),
                ledgers: ledgers.clone(),
                holders: cluster.blob_holders(),
                faults: faults.clone(),
                labels: labels.clone(),
            },
        );
        Ok(Self {
            root,
            boot: boot_id()?,
            node,
            leader,
            ledgers,
            gateway: Arc::new(gateway),
            faults,
            labels,
            programs,
            changed: Notify::new(),
        })
    }

    pub(crate) async fn run(&self, directory: &Path) -> Result<Infallible> {
        let gateway = Arc::clone(&self.gateway);
        let ports = self
            .programs
            .as_ref()
            .map_or_default(|shared| shared.ports.clone());
        let calls = Calls::new(ports.clone(), self.faults.clone());
        let programs = self
            .programs
            .clone()
            .map(|shared| {
                let socket = self.root.private_socket();
                tokio::spawn(calls.clone().serve(bind_owned_socket(&socket)?));
                Ok::<_, Error>(Programs {
                    shared,
                    networks: Vec::new(),
                    calls: socket,
                    volumes: self.root.volumes(),
                    changed: Arc::default(),
                })
            })
            .transpose()?;
        let sandboxes = Sandboxes::new(directory.to_owned(), gateway, programs);
        // The leader gives commands only to a worker that it heard from.
        self.leader.heartbeat(self.report()).await?;
        tokio::select! {
            ended = self.beat() => ended,
            ended = self.follow(sandboxes, &calls) => ended,
            ended = self.tell() => ended,
            ended = self.leader.serve_attachments(&self.ledgers, Arc::new(ports)) => ended,
        }
    }

    async fn beat(&self) -> Result<Infallible> {
        loop {
            time::sleep(HEARTBEAT_INTERVAL).await;
            self.leader.heartbeat(self.report()).await?;
        }
    }

    // Follows the leader's commands and routes, and what the programs do.
    async fn follow(&self, mut sandboxes: Sandboxes, calls: &Calls) -> Result<Infallible> {
        let mut inbox = WorkerJournal::open(&self.root.worker_db())?;
        let mut journal = WorkerJournal::open(&self.root.worker_db())?;
        let programs = sandboxes
            .programs
            .as_ref()
            .map_or_default(|programs| Arc::clone(&programs.changed));
        loop {
            let followed = self.ledgers.followed();
            let mut receiving = pin!(self.leader.receive(&mut inbox, followed));
            let news = loop {
                tokio::select! {
                    news = &mut receiving => break news?,
                    () = programs.notified() => {
                        self.reconcile(&mut journal, &mut sandboxes)?;
                        self.changed.notify_one();
                    }
                }
            };
            if let Some(mut routes) = news.routes {
                self.ledgers.route(self.node, &routes)?;
                self.faults.replace(mem::take(&mut routes.faults));
                self.labels.replace(mem::take(&mut routes.labels));
                calls.route(routes);
            }

            if let (Some(networks), Some(programs)) = (news.networks, &mut sandboxes.programs) {
                programs.networks = networks;
            }

            self.reconcile(&mut journal, &mut sandboxes)?;
            self.changed.notify_one();
        }
    }

    // Tells the leader what became of its commands, and where the ledgers here
    // stand.
    async fn tell(&self) -> Result<Infallible> {
        let mut journal = WorkerJournal::open(&self.root.worker_db())?;
        let mut positions = Every::new(LEDGERS_INTERVAL);
        let mut claimed = false;
        let mut refused = Repeated::default();
        loop {
            let due = positions.due() || mem::take(&mut claimed);
            let ledgers = due.then(|| self.ledgers.report()).flatten();
            let told = ledgers.as_ref().map(|report| report.sequence);
            let faults = self.faults.report();
            let changes = Changes {
                ledgers_settled: self.ledgers.settled(),
                ledgers_stopped: self.ledgers.stopped(),
                ledgers,
                faults: faults.clone(),
                ..Changes::default()
            };
            let reported = self.leader.report(&mut journal, changes).await;
            let failure = reported
                .as_ref()
                .err()
                .map(|error| error.report().to_string());
            refused.update("simulated worker", failure);
            if reported.is_err() {
                time::sleep(RETRY_INTERVAL).await;
                continue;
            }

            self.faults.reported(&faults);
            if let Some(sequence) = told {
                self.ledgers.reported(sequence);
            }

            tokio::select! {
                () = time::sleep(REPORT_INTERVAL) => {}
                () = self.changed.notified() => {}
                () = self.ledgers.claimed() => claimed = true,
            }
        }
    }

    // Makes and removes volumes, which are only directories.
    fn provision(&self, journal: &mut WorkerJournal) -> Result<()> {
        for volume in journal.list_worker_volumes()? {
            let directory = self.root.volumes().join(volume.id.to_string());
            let settled = match volume.state {
                volume::State::Creating => {
                    fs::create_dir_all(directory)?;
                    volume::State::Ready
                }
                volume::State::Deleting => {
                    fs::remove_dir_all(directory).ignore_not_found()?;
                    volume::State::Removed
                }
                _ => continue,
            };
            journal.observe_worker_volume(volume.id, settled)?;
        }
        Ok(())
    }

    fn reconcile(&self, journal: &mut WorkerJournal, sandboxes: &mut Sandboxes) -> Result<()> {
        self.provision(journal)?;
        for attempt in journal.list_execution_collections(None)? {
            let record = WorkerRecord {
                cleanup: CleanupState::ResourcesRemoved,
                ..self.record(attempt.instance, attempt.id, attempt.observed)
            };
            journal.put_attempt(&record, UnixMillis::now())?;
            journal.collected_execution(&record)?;
        }

        for instance in journal.list_execution_instances()? {
            self.settle(journal, sandboxes, &instance)?;
        }
        Ok(())
    }

    fn settle(
        &self,
        journal: &mut WorkerJournal,
        sandboxes: &mut Sandboxes,
        instance: &Instance,
    ) -> Result<()> {
        if instance.observed == ObservedState::Removed {
            return Ok(());
        }

        let ended = instance.observed.ended();
        match instance.desired {
            DesiredState::Running | DesiredState::Stopped if ended => Ok(()),
            DesiredState::Running if killed(instance) => {
                self.end(journal, sandboxes, instance, Ending::Kill)?;
                Ok(())
            }
            DesiredState::Running => {
                let state = sandboxes.run(instance)?;
                if let State::Ended(outcome) = state {
                    return self.ended(journal, sandboxes, instance, outcome);
                }

                let running = ObservedState::Running {
                    application_ready: state == State::Ready,
                    readiness: None,
                    sidecars: Vec::new(),
                    changes: instance.changes,
                };
                let record = self.record(instance.id, instance.attempt, running.clone());
                journal.put_attempt(&record, UnixMillis::now())?;
                Ok(journal.observe_execution(instance.id, instance.attempt, running)?)
            }
            DesiredState::Stopped => {
                self.end(journal, sandboxes, instance, Ending::Stop)?;
                Ok(())
            }
            DesiredState::Absent => {
                if ended || self.end(journal, sandboxes, instance, Ending::Stop)? {
                    self.remove(journal, instance)?;
                }
                Ok(())
            }
        }
    }

    // Ends the sandbox, and answers whether it has ended.
    fn end(
        &self,
        journal: &mut WorkerJournal,
        sandboxes: &mut Sandboxes,
        instance: &Instance,
        ending: Ending,
    ) -> Result<bool> {
        let State::Ended(outcome) = sandboxes.end(instance, ending) else {
            return Ok(false);
        };
        self.ended(journal, sandboxes, instance, outcome)?;
        Ok(true)
    }

    fn ended(
        &self,
        journal: &mut WorkerJournal,
        sandboxes: &mut Sandboxes,
        instance: &Instance,
        outcome: Option<ExitOutcome>,
    ) -> Result<()> {
        let (id, attempt) = (instance.id, instance.attempt);
        sandboxes.remove(attempt)?;
        let stopped = ObservedState::Stopped { outcome };
        let record = WorkerRecord {
            cleanup: CleanupState::TerminationConfirmed,
            ..self.record(id, attempt, stopped.clone())
        };
        journal.put_attempt(&record, UnixMillis::now())?;
        journal.observe_execution(id, attempt, stopped)?;
        let log = RetainedLog::default();
        Ok(journal.complete_execution(id, attempt, &log, &log)?)
    }

    fn remove(&self, journal: &mut WorkerJournal, instance: &Instance) -> Result<()> {
        for attempt in journal.list_execution_attempts(instance.id)? {
            let record = WorkerRecord {
                cleanup: CleanupState::ResourcesRemoved,
                ..self.record(instance.id, attempt.id, ObservedState::Removed)
            };
            journal.put_attempt(&record, UnixMillis::now())?;
        }
        Ok(journal.observe_execution(instance.id, instance.attempt, ObservedState::Removed)?)
    }

    fn record(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
        observed: ObservedState,
    ) -> WorkerRecord {
        WorkerRecord {
            instance,
            attempt,
            host_boot_id: self.boot,
            supervisor: None,
            observed,
            cleanup: CleanupState::Pending,
        }
    }

    fn report(&self) -> Report {
        let memory_mib = MEMORY_BYTES / MIB;
        Report {
            restore: Vec::new(),
            peer_network: None,
            capabilities: [
                Capability::Execution,
                Capability::Attachments,
                Capability::PrivateNetworks,
                Capability::Volumes,
            ]
            .into(),
            ingress: Some(Ingress::InProcess {
                version: versions::CLUSTER_PROTOCOL,
            }),
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            scheduling: Some(Scheduling {
                public_egress: false,
                overhead_mib: OVERHEAD_MIB,
                public_egress_mib: 0,
                gpu_headroom_percent: 0,
            }),
            execution_error: None,
            leaving_ms: None,
            id: self.node,
            boot_id: self.boot,
            architecture: ARCHITECTURE.to_owned(),
            operating_system: OPERATING_SYSTEM.to_owned(),
            runtimes: [Runtime::Firecracker, Runtime::Gvisor].into(),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            capacity: Capacity {
                logical_cpus: CPUS,
                vcpus: CPUS as u64,
                memory_total_mib: memory_mib,
                memory_sizes_mib: memory_mib,
                memory_reserved_mib: 0,
                memory_granted_mib: 0,
                memory_available_mib: memory_mib,
                storage_total_bytes: MEMORY_BYTES,
                storage_available_bytes: MEMORY_BYTES,
                checkpoint_total_bytes: MEMORY_BYTES,
                checkpoint_free_bytes: MEMORY_BYTES,
                gpus: Vec::new(),
            },
            settled_at: UnixMillis::now(),
        }
    }
}

// Whether a fault kills the attempt that the instance has.
fn killed(instance: &Instance) -> bool {
    matches!(
        instance.fault,
        Some(InstanceFault {
            action: InstanceAction::Kill { attempt } | InstanceAction::LoseVolumes { attempt },
            ..
        }) if attempt == instance.attempt
    )
}
