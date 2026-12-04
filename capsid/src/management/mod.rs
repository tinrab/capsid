pub(crate) mod staging;
pub(crate) mod transfer;

use std::{
    collections::HashMap,
    fs::{self, File},
    ops::ControlFlow,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use capsid_host::{IgnoreNotFound, StateLayout, systemd};
use capsid_model::{
    AttemptId, DesiredState, EgressPolicy, Instance, InstanceId, ObservedState, RequestId, Runtime,
    RuntimeMode,
    management::{Desired, Intent, MAX_JOBS, MEMORY_MIB},
    time::UnixMillis,
    versions,
};
use capsid_store::reservation::Reservations;
use capsid_vmm::{Channel, Drivers, ManagementRuntime, Purpose};
use serde::{Deserialize, Serialize};

use crate::{controller::Context, recovery, worker::{Worker, admission::reserved_memory_mib}};
use capsid_disk::{Disk, DiskLease};
use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_fault as fault;
use capsid_error::{Error, Result};

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    context.management.poll(context.worker)
}

fn staging_bytes(runtime: Option<&ManagementRuntime>) -> u64 {
    capsid_protocol::copy::MAX_BYTES
        + runtime.map_or(0, |runtime| {
            runtime.kernel.size_bytes + runtime.runtime.size_bytes
        })
}

const LAUNCH_RETRY_INTERVAL: Duration = Duration::from_secs(1);

// Whether a job's record is kept after its helper is collected. A released
// job is deleted; a retained one stays for its owner to read the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Disposal {
    Retain,

    Release,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Open,

    Closing,

    // The supervisor and its runtime are confirmed gone.
    Terminated,

    // The attempt directory and jail are removed.
    Collected,
}

struct Boot {
    id: AttemptId,
    request: RequestId,
    expires_ms: u64,
    runtime: Option<ManagementRuntime>,
}

#[derive(Serialize, Deserialize)]
struct Job {
    version: u32,
    instance: InstanceId,
    source_attempt: AttemptId,
    request: RequestId,
    config: SupervisorConfig,
    phase: Phase,
    disposal: Disposal,
    error: Option<String>,
}

impl Job {
    fn belongs_to(&self, attempt: AttemptId) -> bool {
        self.version == versions::STATE_RECORD
            && self.config.attempt == attempt
            && self.instance == self.config.instance
            && matches!(self.config.purpose, Purpose::Files { .. })
    }

    fn terminated(&self) -> bool {
        self.phase >= Phase::Terminated
    }

    fn close(&mut self) {
        self.phase = self.phase.max(Phase::Closing);
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum State {
    Pending,
    Ready {
        channel: Channel,
        attempt: AttemptId,
    },
    Terminated {
        error: Option<String>,
    },
}

pub(crate) struct Controller {
    root: PathBuf,
    mode: RuntimeMode,
    drivers: Drivers,
    assets: Option<ManagementRuntime>,
    jobs: HashMap<AttemptId, Job>,
    launches: HashMap<AttemptId, Instant>,
}

impl Controller {
    pub(crate) fn open(
        root: &Path,
        mode: RuntimeMode,
        drivers: Drivers,
        assets: Option<ManagementRuntime>,
        disposal: Disposal,
    ) -> Result<Self> {
        let directory = root.join("management");
        capsid_host::private_directory(&directory)?;
        let garbage = root.join("management-gc");
        capsid_host::private_directory(&garbage)?;
        // Only a job with durable termination proof is renamed here. Partial
        // recursive collection never destroys the active job's recovery record.
        for entry in fs::read_dir(&garbage)? {
            let entry = entry?;
            entry
                .file_name()
                .to_str()
                .ok_or_else(|| Error::internal("invalid management garbage name"))?
                .parse::<AttemptId>()?;
            capsid_host::private_directory(&entry.path())?;
            fs::remove_dir_all(entry.path())?;
        }

        capsid_host::sync_directory(&garbage)?;
        let mut jobs = HashMap::new();
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let attempt: AttemptId = entry
                .file_name()
                .to_str()
                .ok_or_else(|| Error::internal("invalid management job name"))?
                .parse()?;
            let path = entry.path().join("job.json");
            // Metadata is published before any supervisor launch. A crash before
            // publication owns only this empty staging directory.
            let mut job: Job = match capsid_host::read_json_optional(&path)? {
                Some(job) => job,
                None => {
                    for temporary in fs::read_dir(entry.path())? {
                        let temporary = temporary?;
                        let metadata = fs::symlink_metadata(temporary.path())?;
                        let name = temporary.file_name();
                        let id = name
                            .to_str()
                            .and_then(|name| name.strip_prefix('.'))
                            .and_then(|name| name.strip_suffix(".tmp"));
                        if !metadata.is_file()
                            || id.is_none_or(|id| id.parse::<uuid::Uuid>().is_err())
                        {
                            return Err(Error::internal(
                                "unrecognized unpublished management metadata; collection refused",
                            ));
                        }

                        fs::remove_file(temporary.path())?;
                    }

                    fs::remove_dir(entry.path())?;
                    continue;
                }
            };
            if !job.belongs_to(attempt) || jobs.len() >= MAX_JOBS {
                return Err(Error::internal(
                    "invalid management job identity, role, or count",
                ));
            }

            // HTTP tasks from the old controller no longer exist. Stop and
            // collect their helper before permitting another writer.
            job.close();
            job.disposal = disposal;
            capsid_host::atomic_json(&path, &job)?;
            jobs.insert(attempt, job);
        }
        Ok(Self {
            root: root.to_owned(),
            mode,
            drivers,
            assets,
            jobs,
            launches: HashMap::new(),
        })
    }

    fn directory(&self, id: AttemptId) -> PathBuf {
        self.root.join("management").join(id.to_string())
    }

    fn save(&self, job: &Job) -> Result<()> {
        Ok(capsid_host::atomic_json(
            &self.directory(job.config.attempt).join("job.json"),
            job,
        )?)
    }

    pub(crate) fn busy(&self, instance: InstanceId) -> bool {
        self.jobs
            .values()
            .any(|job| job.instance == instance && !job.terminated())
    }

    pub(crate) fn reservations(&self) -> Result<Reservations> {
        self.jobs
            .values()
            .try_fold(Reservations::default(), |sum, job| {
                let runtime = match &job.config.purpose {
                    Purpose::Files { runtime, .. } => runtime.as_ref(),
                    _ => None,
                };
                Ok(sum
                    + Reservations {
                        memory_mib: if job.terminated() {
                            0
                        } else {
                            reserved_memory_mib(&job.config.spec)?
                        },
                        disk_bytes: staging_bytes(runtime),
                    })
            })
    }

    pub(crate) fn start(
        &mut self,
        instance: &Instance,
        request: RequestId,
        worker: &mut Worker,
        all: &[Instance],
    ) -> Result<AttemptId> {
        self.start_job(
            instance,
            Boot {
                id: AttemptId::new(),
                request,
                expires_ms: UnixMillis::now()
                    .after(capsid_protocol::copy::DEADLINE.as_millis() as u64)
                    .as_ms(),
                runtime: self.assets.clone(),
            },
            worker,
            all,
        )
    }

    pub(crate) fn start_authorized(
        &mut self,
        instance: &Instance,
        intent: &Intent,
        runtime: Option<ManagementRuntime>,
        worker: &mut Worker,
        all: &[Instance],
    ) -> Result<AttemptId> {
        intent.validate()?;
        if intent.instance != instance.id
            || intent.source_attempt != instance.attempt
            || intent.desired != Desired::Open
            || UnixMillis::now().reached(intent.expires_ms)
            || staging_bytes(runtime.as_ref()) > intent.temporary_bytes
        {
            return Err(Error::denied(
                "management boot differs from its live reservation",
            ));
        }
        self.start_job(
            instance,
            Boot {
                id: intent.id,
                request: intent.request,
                expires_ms: intent.expires_ms,
                runtime,
            },
            worker,
            all,
        )
    }

    fn start_job(
        &mut self,
        instance: &Instance,
        boot: Boot,
        worker: &mut Worker,
        all: &[Instance],
    ) -> Result<AttemptId> {
        if self.busy(instance.id) || self.jobs.len() >= MAX_JOBS {
            return Err(Error::busy(
                "file-management capacity is busy; retry after the active copy finishes",
            ));
        }

        if instance.desired == DesiredState::Absent
            || !matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            )
            || !worker.instance_terminated(instance)?
        {
            return Err(Error::busy(
                "file management requires confirmed application VM termination",
            ));
        }

        if !self.retained(instance)? {
            return Err(Error::not_found(
                "instance has no retained writable filesystem",
            ));
        }

        let mut spec = instance.spec.clone();
        spec.private_network = None;
        spec.egress = EgressPolicy::None;
        spec.published_ports.clear();
        spec.resources.vcpus = 1;
        spec.resources.memory_mib = MEMORY_MIB;
        worker.admit_management(
            &spec,
            all,
            staging_bytes(boot.runtime.as_ref()).div_ceil(1024 * 1024),
        )?;
        let attempt = boot.id;
        if self.directory(attempt).try_exists()? || self.root.attempt(attempt).try_exists()? {
            return Err(Error::conflict(
                "management identity has prior recovery metadata",
            ));
        }

        let job = Job {
            version: versions::STATE_RECORD,
            instance: instance.id,
            source_attempt: instance.attempt,
            request: boot.request,
            config: SupervisorConfig {
                restricted_context: None,
                restore: None,
                startup_workspaces: Vec::new(),
                private_context: None,
                publisher: None,
                require_existing_disk: true,
                purpose: Purpose::Files {
                    expires_ms: boot.expires_ms,
                    runtime: boot.runtime,
                },
                network: Default::default(),
                instance: instance.id,
                attempt,
                spec,
                mode: self.mode,
                runtime: self.drivers.runtime(instance.spec.runtime)?,
            },
            phase: Phase::Open,
            disposal: Disposal::Retain,
            error: None,
        };
        capsid_host::private_directory(&self.directory(attempt))?;
        self.save(&job)?;
        self.jobs.insert(attempt, job);
        // Poll owns bootstrap from this point; failure or controller loss never
        // discards the reservation or creates a second logical job.
        Ok(attempt)
    }

    fn retained(&self, instance: &Instance) -> Result<bool> {
        Ok(match instance.spec.runtime {
            Runtime::Firecracker => self
                .root
                .join("instances")
                .join(instance.id.to_string())
                .join("private.ext4")
                .try_exists()?,
            Runtime::Docker => self.drivers.engine()?.exists(instance.id)?,
        })
    }

    pub(crate) fn close(&mut self, id: AttemptId, disposal: Disposal) -> Result<()> {
        let path = self.directory(id).join("job.json");
        let job = self
            .jobs
            .get_mut(&id)
            .ok_or_else(|| Error::not_found("management job not found"))?;
        if job.phase >= Phase::Closing && job.disposal >= disposal {
            return Ok(());
        }

        job.close();
        job.disposal = job.disposal.max(disposal);
        Ok(capsid_host::atomic_json(&path, job)?)
    }

    pub(crate) fn state(&self, id: AttemptId) -> Result<State> {
        let job = self
            .jobs
            .get(&id)
            .ok_or_else(|| Error::not_found("management job not found"))?;
        if job.phase == Phase::Collected {
            return Ok(State::Terminated {
                error: job.error.clone(),
            });
        }

        let snapshot = self.snapshot(id)?;
        if job.phase == Phase::Open
            && snapshot
                .is_some_and(|snapshot| matches!(snapshot.observed, ObservedState::Running { .. }))
        {
            return Ok(State::Ready {
                channel: Channel::of(&self.root, &job.config.launch()),
                attempt: id,
            });
        }
        Ok(State::Pending)
    }

    fn snapshot(&self, id: AttemptId) -> Result<Option<Snapshot>> {
        match capsid_host::read_json_optional::<Snapshot>(&self.root.attempt(id).status())? {
            Some(snapshot)
                if snapshot.attempt == id && snapshot.schema_version == versions::STATE_RECORD =>
            {
                Ok(Some(snapshot))
            }
            Some(_) => Err(Error::internal("invalid file-management snapshot")),
            None => Ok(None),
        }
    }

    pub(crate) fn poll(&mut self, worker: &mut Worker) -> Result<()> {
        let ids: Vec<_> = self.jobs.keys().copied().collect();
        let mut failed = None;
        for id in ids {
            if let Err(error) = self.poll_one(id, worker) {
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    pub(crate) fn ids(&self) -> Vec<AttemptId> {
        self.jobs.keys().copied().collect()
    }

    pub(crate) fn matches(&self, intent: &Intent) -> bool {
        self.jobs.get(&intent.id).is_some_and(|job|job.instance==intent.instance
            && job.source_attempt==intent.source_attempt && job.request==intent.request
            && matches!(job.config.purpose,Purpose::Files{expires_ms,..} if expires_ms==intent.expires_ms))
    }

    fn poll_one(&mut self, id: AttemptId, worker: &mut Worker) -> Result<()> {
        let mut job = self
            .jobs
            .remove(&id)
            .ok_or_else(|| Error::internal("management job disappeared"))?;
        let result = self.advance(&mut job, worker);
        match result {
            Ok(true) => {
                self.launches.remove(&id);
            }
            result => {
                self.jobs.insert(id, job);
                result?;
            }
        }
        Ok(())
    }

    fn advance(&mut self, job: &mut Job, worker: &mut Worker) -> Result<bool> {
        let phase = job.phase;
        let had_error = job.error.is_some();
        if !job.terminated() {
            if self.watch(job, worker)?.is_break() {
                return Ok(false);
            }

            if !job.terminated() && (job.phase != phase || job.error.is_some() != had_error) {
                self.save(job)?;
            }
        }

        if !job.terminated() {
            return Ok(false);
        }
        self.collect(job, phase)
    }

    fn watch(&mut self, job: &mut Job, worker: &mut Worker) -> Result<ControlFlow<()>> {
        let id = job.config.attempt;
        let directory = self.root.attempt(id);
        capsid_host::private_directory(&directory)?;
        if !directory.supervisor().try_exists()? {
            capsid_host::atomic_json(&directory.supervisor(), &job.config)?;
        }

        if job.phase == Phase::Closing && !directory.stop().try_exists()? {
            capsid_host::atomic_json(
                &directory.stop(),
                &StopIntent {
                    requested_ms: UnixMillis::now().as_ms(),
                    grace_ms: 0,
                },
            )?;
        }

        // A missing snapshot is bootstrap, not proof of no launch. A
        // duplicate supervisor must acquire the same claim and observe stop.
        match self.snapshot(id)? {
            Some(snapshot) => {
                self.observe(job, &snapshot)?;
                Ok(ControlFlow::Continue(()))
            }
            None => self.launch(job, worker),
        }
    }

    fn observe(&self, job: &mut Job, snapshot: &Snapshot) -> Result<()> {
        if matches!(
            snapshot.observed,
            ObservedState::Unknown { .. } | ObservedState::Failed { .. }
        ) {
            if job.error.is_none() {
                job.error = Some(format!("file-management guest: {:?}", snapshot.observed));
            }

            job.close();
        }

        let old_boot = snapshot.host_boot_id != capsid_host::boot_id()?;
        if !old_boot && capsid_host::process_is_live(&snapshot.supervisor)? {
            return Ok(());
        }

        let id = job.config.attempt;
        let ended = old_boot || self.runtime_ended(job, snapshot)?;
        if !ended || !service_stopped(job.config.mode, id)? {
            return Ok(());
        }

        let clean = matches!(snapshot.runtime, ProcessState::Exited { .. })
            && matches!(snapshot.observed, ObservedState::Stopped { .. });
        if job.phase != Phase::Closing || !clean {
            job.error.get_or_insert_with(|| {
                "file-management supervisor ended without a confirmed clean result".to_owned()
            });
        }

        job.phase = Phase::Terminated;
        Ok(())
    }

    fn runtime_ended(&self, job: &Job, snapshot: &Snapshot) -> Result<bool> {
        match &snapshot.runtime {
            ProcessState::NotStarted | ProcessState::Exited { .. } => Ok(true),
            ProcessState::Running { process } => {
                if capsid_host::process_is_live(process)? {
                    capsid_host::terminate_process(process)?;
                    Ok(false)
                } else {
                    Ok(true)
                }
            }
            ProcessState::Starting => Ok(DiskLease::owner_terminated(
                &self.root,
                Disk::Instance(job.instance),
                job.config.attempt,
            )?),
        }
    }

    fn launch(&mut self, job: &Job, worker: &mut Worker) -> Result<ControlFlow<()>> {
        let id = job.config.attempt;
        if self
            .launches
            .get(&id)
            .is_some_and(|last| last.elapsed() < LAUNCH_RETRY_INTERVAL)
        {
            return Ok(ControlFlow::Continue(()));
        }

        // Persist the launch marker before the external launcher. Stop
        // recovery can safely retry only the unclaimed bootstrap.
        let directory = self.root.attempt(id);
        if !directory.launch_intent().try_exists()? {
            fs::write(
                directory.launch_intent(),
                b"file-management supervisor bootstrap\n",
            )?;
            File::open(directory.launch_intent())?.sync_all()?;
            capsid_host::sync_directory(&directory)?;
        }

        if fault::run_blocked(&self.root, "management_bootstrap", job.request)? {
            return Ok(ControlFlow::Break(()));
        }

        self.launches.insert(id, Instant::now());
        worker.launch_supervisor(id, &job.config.spec)?;
        Ok(ControlFlow::Continue(()))
    }

    fn collect(&self, job: &mut Job, phase: Phase) -> Result<bool> {
        // This durable proof precedes deleting the supervisor snapshot.
        if phase < Phase::Terminated
            && let Err(error) = self.save(job)
        {
            job.phase = phase;
            return Err(error);
        }

        let id = job.config.attempt;
        let directory = self.root.attempt(id);
        if directory.try_exists()? {
            fs::remove_dir_all(&directory)?;
        }

        let jail = self.root.join("jails/firecracker").join(id.to_string());
        if jail.try_exists()? {
            fs::remove_dir_all(jail)?;
        }

        if job.phase < Phase::Collected {
            job.phase = Phase::Collected;
            if let Err(error) = self.save(job) {
                job.phase = Phase::Terminated;
                return Err(error);
            }
        }

        if job.disposal == Disposal::Release {
            return self.discard(job);
        }
        Ok(false)
    }

    fn discard(&self, job: &Job) -> Result<bool> {
        let id = job.config.attempt;
        let active = self.directory(id);
        let garbage = self.root.join("management-gc").join(id.to_string());
        if active.try_exists()? {
            if garbage.try_exists()? {
                return Err(Error::internal("management garbage identity collision"));
            }

            fs::rename(active, &garbage)?;
            capsid_host::sync_directory(self.root.join("management"))?;
            capsid_host::sync_directory(self.root.join("management-gc"))?;
        }

        if fault::run_blocked(&self.root, "management_gc_renamed", job.request)? {
            return Ok(false);
        }

        if garbage.try_exists()? {
            fs::remove_dir_all(garbage)?;
        }

        capsid_host::sync_directory(self.root.join("management"))?;
        capsid_host::sync_directory(self.root.join("management-gc"))?;
        Ok(true)
    }
}

fn service_stopped(mode: RuntimeMode, attempt: AttemptId) -> Result<bool> {
    if mode == RuntimeMode::DiagnosticUnjailed {
        return Ok(true);
    }

    Ok(systemd::is_stopped(attempt)?)
}

pub(crate) fn recovery_blockers(root: &Path) -> Result<Vec<AttemptId>> {
    let mut blocked = Vec::new();
    for directory in capsid_host::sorted_entries(&root.join("management"))? {
        let attempt = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::internal("invalid management directory"))?
            .parse::<AttemptId>()?;
        let path = directory.join("job.json");
        if fs::symlink_metadata(&path).ignore_not_found()?.is_none() {
            if !capsid_host::sorted_entries(&directory)?.is_empty() {
                blocked.push(attempt);
            }

            continue;
        }

        capsid_host::require_regular_file(&path)?;

        let job: Job = capsid_host::read_json(&path)?;
        if !job.belongs_to(attempt) {
            return Err(Error::internal("invalid management recovery receipt"));
        }
        if !job.terminated() || job.disposal != Disposal::Release {
            blocked.push(attempt);
        }
    }
    Ok(blocked)
}
