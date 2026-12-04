mod management;

use std::{
    fs,
    num::NonZeroU64,
    path::PathBuf,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use capsid_egress::grants::{Handle, Scope};
use capsid_error::{Error, Result};
use capsid_host::{
    StateLayout, diagnostic,
    secret::{HostKey, LaunchEnvironment},
};
use capsid_model::{
    Attempt, AttemptId, Instance, InstanceId, MIB, NodeId, ObservedState,
    checkpoint::RestoreSource, logs::RetainedLog, worker::WorkerRecord,
};
use capsid_placement::{
    node::{Capability, Report},
    reservation::Reservations,
};
use capsid_protocol::ErrorReport;
use capsid_relocation::capture;
use capsid_volume::{self as volume, Controller as Volumes};
use capsid_worker::{IntentStore, Worker};
use capsid_worker_journal::WorkerJournal;
pub use management::Handle as ManagementHandle;

use crate::secret_environment;

const COMMAND_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Clone, Default)]
pub struct Authority {
    pub secrets: Option<secret_environment::Source>,
    pub egress: Option<capsid_egress_authority::Source>,
}

struct Journal<'a> {
    journal: &'a mut WorkerJournal,
    authority: &'a Authority,
}

fn unavailable(what: &str) -> Error {
    Error::unsupported(format!("this worker has no {what} adapter"))
}

impl IntentStore for Journal<'_> {
    fn accepted_command(&self, instance: &Instance) -> Result<NonZeroU64> {
        self.journal.accepted_command(instance)
    }

    fn restricted_authority(&self) -> Option<PathBuf> {
        self.authority.egress.as_ref().map(|source| source.socket())
    }

    fn finish_egress(&mut self, owner: Scope, proof: Option<WorkerRecord>) -> Result<()> {
        let source = self
            .authority
            .egress
            .as_ref()
            .ok_or_else(|| unavailable("network authority"))?;
        let proof =
            proof.ok_or_else(|| Error::internal("network cleanup ownership proof missing"))?;
        source.finish(owner, proof)
    }

    fn launch_egress_grant(&mut self, instance: &Instance, _node: NodeId) -> Result<Handle> {
        let source = self
            .authority
            .egress
            .as_ref()
            .ok_or_else(|| unavailable("network authority"))?;
        source.launch(instance, self.journal.accepted_command(instance)?)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        _key: Option<&HostKey>,
    ) -> Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }
        self.authority
            .secrets
            .as_ref()
            .ok_or_else(|| unavailable("secret delivery"))?
            .fetch(instance)
    }

    fn management_busy(&self, id: InstanceId) -> Result<bool> {
        Ok(self.journal.management_busy(id)?)
    }

    fn checkpoint_capture_pending(&self, instance: InstanceId) -> Result<bool> {
        Ok(self.journal.checkpoint_capture_pending(instance)?)
    }

    fn checkpoint_restore_source(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
    ) -> Result<Option<RestoreSource>> {
        Ok(self.journal.checkpoint_restore_source(instance, attempt)?)
    }

    fn instances(&self) -> Result<Vec<Instance>> {
        self.journal.instances()
    }

    fn instance(&self, id: InstanceId) -> Result<Instance> {
        self.journal.instance(id)
    }

    fn attempts(&self, id: InstanceId) -> Result<Vec<Attempt>> {
        self.journal.attempts(id)
    }

    fn observe(&mut self, id: InstanceId, attempt: AttemptId, state: ObservedState) -> Result<()> {
        self.journal.observe(id, attempt, state)
    }

    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> Result<bool> {
        self.journal.complete(id, attempt, application, serial)
    }
}

// How the worker thread ends: a graceful stop shuts management helpers down
// first, and a crash, which tests stage, leaves them for recovery.
enum Stop {
    Graceful,
    #[cfg(test)]
    Crash,
}

pub struct Enrolled {
    report: Arc<Mutex<Result<Report, Arc<Error>>>>,
    stop: mpsc::SyncSender<Stop>,
    task: Option<thread::JoinHandle<()>>,
    management: ManagementHandle,
}

impl Enrolled {
    pub fn start(mut worker: Worker, authority: Authority) -> Result<Self> {
        if authority.egress.is_some() {
            worker.enable_egress_authority();
        }

        let mut intents = WorkerJournal::open(&worker.root.worker_db())?;
        intents.check_execution_history()?;
        let known = intents.list_worker_volumes()?;
        let volume_root = worker.root.volumes();
        if volume_root.try_exists()? {
            for entry in fs::read_dir(&volume_root)? {
                let entry = entry?;
                if !known
                    .iter()
                    .any(|volume| entry.file_name() == volume.id.to_string().as_str())
                {
                    return Err(Error::internal(
                        "unrecognized worker volume storage; restore accepted catalogue before starting this agent",
                    ));
                }
            }
        }

        let volumes = Volumes::open(&worker.root, worker.mode, worker.drivers.clone())?;
        let reserved = volume::reservations(&worker.root, &intents).ok();
        worker.reserve_volumes(reserved);
        let mut management = management::Coordinator::open(&worker, &intents)?;
        management.poll(&mut worker, &mut intents)?;
        let report = Arc::new(Mutex::new(Ok(inspect(&worker)?)));
        let saved = Arc::clone(&report);
        let (stop, stopping) = mpsc::sync_channel(1);
        let (commands, receiving) = mpsc::sync_channel(16);
        let runtime = Runtime {
            worker,
            intents,
            volumes,
            management,
            authority,
        };
        let task = thread::Builder::new()
            .name("capsid-worker".into())
            .spawn(move || runtime.run(&saved, &stopping, &receiving))?;
        Ok(Self {
            report,
            stop,
            task: Some(task),
            management: ManagementHandle::new(commands),
        })
    }

    pub fn management(&self) -> ManagementHandle {
        self.management.clone()
    }

    #[cfg(test)]
    fn crash(mut self) {
        let _ = self.stop.send(Stop::Crash);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }

    pub fn inspect(&self) -> Result<Report> {
        if self.task.as_ref().is_none_or(|task| task.is_finished()) {
            return Err(Error::internal("worker runtime stopped unexpectedly"));
        }
        capsid_host::lock(&self.report)
            .as_ref()
            .map(Clone::clone)
            .map_err(|error| {
                Error::new(error.category(), "worker report failed").with_source(Arc::clone(error))
            })
    }
}

// What the worker thread owns.
struct Runtime {
    worker: Worker,
    intents: WorkerJournal,
    volumes: Volumes,
    management: management::Coordinator,
    authority: Authority,
}

impl Runtime {
    // Reconciles until a stop arrives or the handle that sends commands is gone.
    fn run(
        mut self,
        report: &Mutex<Result<Report, Arc<Error>>>,
        stopping: &mpsc::Receiver<Stop>,
        commands: &mpsc::Receiver<management::Message>,
    ) {
        loop {
            if let Ok(stop) = stopping.try_recv() {
                if matches!(stop, Stop::Graceful) {
                    self.management
                        .shutdown(&mut self.worker, &mut self.intents);
                }

                break;
            }

            *capsid_host::lock(report) = self.reconcile().map_err(Arc::new);
            match commands.recv_timeout(COMMAND_POLL_INTERVAL) {
                Ok(command) => {
                    self.management
                        .dispatch(command, &mut self.worker, &mut self.intents);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }

    // One pass over management, checkpoints, volumes, and instances; returns the
    // node report the controller reads next.
    fn reconcile(&mut self) -> Result<Report> {
        let (worker, intents) = (&mut self.worker, &mut self.intents);
        if let Err(error) = self.management.poll(worker, intents) {
            diagnostic::error!("worker management cleanup: {}", error.report());
        }

        if let Err(error) = capture::poll_worker(&worker.root, intents) {
            diagnostic::error!("worker checkpoints: {}", error.report());
        }

        let volume_result = poll_volumes(&mut self.volumes, worker, intents);
        let reserved = volume::reservations(&worker.root, &*intents).ok();
        worker.reserve_volumes(reserved);
        if let Err(error) = volume_result {
            diagnostic::error!("worker volume reconciliation: {}", error.report());
        }

        worker
            .reconcile(&mut Journal {
                journal: intents,
                authority: &self.authority,
            })
            .and_then(|()| worker.collect_remote_history(intents))
            .and_then(|()| inspect(worker))
    }
}

fn inspect(worker: &Worker) -> Result<Report> {
    let mut report = worker.inspect_node()?;
    if volume::check_backend(&worker.root).is_ok() {
        report.capabilities.insert(Capability::RemoteVolumes);
    }
    Ok(report)
}

fn poll_volumes(
    jobs: &mut Volumes,
    worker: &mut Worker,
    intents: &mut WorkerJournal,
) -> Result<()> {
    let all = intents.list_execution_instances()?;
    let root = worker.root.clone();
    jobs.poll_admitted(intents, |volume, volumes| {
        let total = volumes
            .iter()
            .try_fold(Reservations::default(), |total, volume| {
                Ok::<_, Error>(total + volume::reservation(&root, volume)?)
            })?;
        let own = volume::reservation(&root, volume)?;
        worker.reserve_volumes(Some(Reservations {
            memory_mib: total.memory_mib.saturating_sub(own.memory_mib),
            disk_bytes: total.disk_bytes.saturating_sub(own.disk_bytes),
        }));
        let result = worker
            .admit_volume(own.disk_bytes.div_ceil(MIB), &all)
            .is_ok();
        worker.reserve_volumes(Some(total));
        Ok(result)
    })
}

impl Drop for Enrolled {
    fn drop(&mut self) {
        let _ = self.stop.try_send(Stop::Graceful);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}
