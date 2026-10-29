//! An enrolled agent keeps reconciling accepted work during controller outages.

use crate::node::Capability;
use std::{
    io,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};

use std::{num::NonZeroU64, path::PathBuf};

use super::{IntentStore, Worker};
use crate::{
    domain::{Attempt, AttemptId, Instance, InstanceId, NodeId, ObservedState, WorkerRecord},
    egress::grants::{Handle, Scope},
    logs::RetainedLog,
    node::Inspection,
    secrets::{HostKey, LaunchEnvironment},
    store::WorkerJournal,
};

type Report = Result<Inspection, (io::ErrorKind, String)>;

mod management;
pub(crate) use management::Handle as ManagementHandle;

/// Controller authority adapters an enrolled runtime uses for attempt-scoped access.
#[derive(Clone, Default)]
pub(crate) struct Authority {
    pub secrets: Option<crate::cluster::secret_environment::Source>,
    pub egress: Option<crate::cluster::egress::Source>,
}

/// Accepted execution intent plus the authority adapters of an enrolled worker.
struct Enrolled<'a> {
    journal: &'a mut WorkerJournal,
    authority: &'a Authority,
}

fn unavailable(what: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("this worker has no {what} adapter"),
    )
}

impl IntentStore for Enrolled<'_> {
    fn accepted_command(&self, instance: &Instance) -> io::Result<NonZeroU64> {
        self.journal.accepted_command(instance)
    }
    fn restricted_authority(&self) -> Option<PathBuf> {
        self.authority.egress.as_ref().map(|source| source.socket())
    }
    fn finish_egress(&mut self, owner: Scope, proof: Option<WorkerRecord>) -> io::Result<()> {
        let source = self
            .authority
            .egress
            .as_ref()
            .ok_or_else(|| unavailable("network authority"))?;
        let proof =
            proof.ok_or_else(|| io::Error::other("network cleanup ownership proof missing"))?;
        source.finish(owner, proof)
    }
    fn launch_egress_grant(&mut self, instance: &Instance, _node: NodeId) -> io::Result<Handle> {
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
    ) -> io::Result<Option<LaunchEnvironment>> {
        if instance.spec.secret_environment.is_empty() {
            return Ok(None);
        }
        self.authority
            .secrets
            .as_ref()
            .ok_or_else(|| unavailable("secret delivery"))?
            .fetch(instance)
    }
    fn management_busy(&self, id: InstanceId) -> io::Result<bool> {
        self.journal.management_busy(id)
    }
    fn instances(&self) -> io::Result<Vec<Instance>> {
        self.journal.instances()
    }
    fn instance(&self, id: InstanceId) -> io::Result<Instance> {
        self.journal.instance(id)
    }
    fn attempts(&self, id: InstanceId) -> io::Result<Vec<Attempt>> {
        self.journal.attempts(id)
    }
    fn observe(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        state: ObservedState,
    ) -> io::Result<()> {
        self.journal.observe(id, attempt, state)
    }
    fn complete(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        application: &RetainedLog,
        serial: &RetainedLog,
    ) -> io::Result<bool> {
        self.journal.complete(id, attempt, application, serial)
    }
}

pub(crate) struct Runtime {
    report: Arc<Mutex<Report>>,
    stop: mpsc::SyncSender<bool>,
    task: Option<thread::JoinHandle<()>>,
    management: ManagementHandle,
}

impl Runtime {
    pub(crate) fn start(mut worker: Worker, authority: Authority) -> io::Result<Self> {
        if authority.egress.is_some() {
            worker.enable_egress_authority();
        }
        let mut intents =
            WorkerJournal::open(&worker.root.join("worker.db")).map_err(io::Error::other)?;
        intents.check_execution_history()?;
        let known = intents.worker_volumes()?;
        let volume_root = worker.root.join("volumes");
        if volume_root.try_exists()? {
            for entry in std::fs::read_dir(&volume_root)? {
                let entry = entry?;
                if !known
                    .iter()
                    .any(|volume| entry.file_name() == volume.id.to_string().as_str())
                {
                    return Err(io::Error::other(
                        "unrecognized worker volume storage; restore accepted catalogue before starting this agent",
                    ));
                }
            }
        }
        let mut volumes =
            crate::volume_jobs::Jobs::open(&worker.root, worker.paths.cell.clone(), worker.mode)?;
        worker.reserved_volumes = crate::volume_jobs::reservations(&worker.root, &intents).ok();
        let mut management = management::Coordinator::open(&worker, &intents)?;
        management.poll(&mut worker, &mut intents)?;
        let report = Arc::new(Mutex::new(Ok(inspect(&worker)?)));
        let saved = Arc::clone(&report);
        let (stop, stopping) = mpsc::sync_channel(1);
        let (commands, receiving) = mpsc::sync_channel(16);
        let task = thread::Builder::new()
            .name("cell-worker".into())
            .spawn(move || {
                loop {
                    if let Ok(graceful) = stopping.try_recv() {
                        if graceful {
                            management.shutdown(&mut worker, &mut intents);
                        }
                        break;
                    }
                    if let Err(error) = management.poll(&mut worker, &mut intents) {
                        eprintln!("worker management cleanup: {error}");
                    }
                    let volume_result = poll_volumes(&mut volumes, &mut worker, &mut intents);
                    worker.reserved_volumes =
                        crate::volume_jobs::reservations(&worker.root, &intents).ok();
                    if let Err(error) = volume_result {
                        eprintln!("worker volume reconciliation: {error}");
                    }
                    let current = worker
                        .reconcile(&mut Enrolled {
                            journal: &mut intents,
                            authority: &authority,
                        })
                        .and_then(|()| worker.collect_remote_history(&mut intents))
                        .and_then(|()| inspect(&worker))
                        .map_err(|error| (error.kind(), error.to_string()));
                    let Ok(mut slot) = saved.lock() else { break };
                    *slot = current;
                    drop(slot);
                    match receiving.recv_timeout(Duration::from_millis(100)) {
                        Ok(command) => management.dispatch(command, &mut worker, &mut intents),
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
            })?;
        Ok(Self {
            report,
            stop,
            task: Some(task),
            management: ManagementHandle::new(commands),
        })
    }

    pub(crate) fn management(&self) -> ManagementHandle {
        self.management.clone()
    }

    #[cfg(test)]
    fn crash(mut self) {
        let _ = self.stop.send(false);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }

    pub(crate) fn inspect(&self) -> io::Result<Inspection> {
        if self.task.as_ref().is_none_or(|task| task.is_finished()) {
            return Err(io::Error::other("worker runtime stopped unexpectedly"));
        }
        self.report
            .lock()
            .map_err(|_| io::Error::other("worker runtime report is unavailable"))?
            .as_ref()
            .map(Clone::clone)
            .map_err(|(kind, reason)| io::Error::new(*kind, reason.clone()))
    }
}

fn inspect(worker: &Worker) -> io::Result<Inspection> {
    let mut report = worker.inspect_node()?;
    if crate::volume_jobs::check_backend(&worker.root).is_ok() {
        report.capabilities.insert(Capability::RemoteVolumes);
    }
    Ok(report)
}

fn poll_volumes(
    jobs: &mut crate::volume_jobs::Jobs,
    worker: &mut Worker,
    intents: &mut WorkerJournal,
) -> io::Result<()> {
    let all = intents.execution_instances()?;
    let root = worker.root.clone();
    jobs.poll_admitted(intents, |volume, volumes| {
        let total = volumes.iter().try_fold(
            crate::admission::Reservations::default(),
            |total, volume| {
                Ok::<_, io::Error>(total + crate::volume_jobs::reservation(&root, volume)?)
            },
        )?;
        let own = crate::volume_jobs::reservation(&root, volume)?;
        worker.reserved_volumes = Some(crate::admission::Reservations {
            memory_mib: total.memory_mib.saturating_sub(own.memory_mib),
            disk_bytes: total.disk_bytes.saturating_sub(own.disk_bytes),
        });
        let result = worker
            .admit_volume(own.disk_bytes.div_ceil(1024 * 1024), &all)
            .is_ok();
        worker.reserved_volumes = Some(total);
        Ok(result)
    })
}

impl Drop for Runtime {
    fn drop(&mut self) {
        let _ = self.stop.try_send(true);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}
