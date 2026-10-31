//! Temporary file-management VM jobs, independent of application lifecycle.

use crate::{
    runtime::{Channel, docker},
    versions,
};
use std::{
    collections::HashMap,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
pub(crate) mod preparation;
pub(crate) mod transfer;

fn staging_bytes(runtime: Option<&supervisor::ManagementRuntime>) -> u64 {
    cell_files::MAX_BYTES
        + runtime.map_or(0, |runtime| {
            runtime.kernel.size_bytes + runtime.runtime.size_bytes
        })
}

use crate::{
    admission::Reservations,
    disk::{Disk, DiskLease},
    domain::{AttemptId, DesiredState, Instance, InstanceId, ObservedState, RequestId, Runtime},
    egress::EgressPolicy,
    fault, host,
    remote_management::Desired,
    remote_management::Intent,
    supervisor::{
        self, ProcessState, Purpose, RuntimeMode, Snapshot, StopIntent, SupervisorConfig,
    },
    worker::{DriverPaths, Worker},
};

const MAX_JOBS: usize = cell_protocol::copy::MAX_ACTIVE;
const MEMORY_MIB: u32 = 256;

/// Local HTTP tasks disappear on restart; enrolled workers must first journal proof.
pub(crate) enum Recovery {
    Release,
    Retain,
}

struct Boot {
    id: AttemptId,
    request: RequestId,
    expires_ms: u64,
    runtime: Option<supervisor::ManagementRuntime>,
}

#[derive(Serialize, Deserialize)]
struct Job {
    version: u32,
    instance: InstanceId,
    source_attempt: AttemptId,
    request: RequestId,
    config: SupervisorConfig,
    closing: bool,
    released: bool,
    terminated: bool,
    collected: bool,
    error: Option<String>,
}

/// Private actor result. Endpoints never expose host paths to external clients.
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

pub(crate) struct Jobs {
    root: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    assets: Option<supervisor::ManagementRuntime>,
    jobs: HashMap<AttemptId, Job>,
    launches: HashMap<AttemptId, Instant>,
}

impl Jobs {
    pub fn open(
        root: &Path,
        mode: RuntimeMode,
        paths: DriverPaths,
        assets: Option<supervisor::ManagementRuntime>,
        recovery: Recovery,
    ) -> io::Result<Self> {
        let directory = root.join("management");
        supervisor::private_directory(&directory)?;
        let garbage = root.join("management-gc");
        supervisor::private_directory(&garbage)?;
        // Only a job with durable termination proof is renamed here. Partial
        // recursive collection never destroys the active job's recovery record.
        for entry in fs::read_dir(&garbage)? {
            let entry = entry?;
            entry
                .file_name()
                .to_str()
                .ok_or_else(|| io::Error::other("invalid management garbage name"))?
                .parse::<AttemptId>()
                .map_err(io::Error::other)?;
            supervisor::private_directory(&entry.path())?;
            fs::remove_dir_all(entry.path())?;
        }
        File::open(&garbage)?.sync_all()?;
        let mut jobs = HashMap::new();
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let attempt: AttemptId = entry
                .file_name()
                .to_str()
                .ok_or_else(|| io::Error::other("invalid management job name"))?
                .parse()
                .map_err(io::Error::other)?;
            let path = entry.path().join("job.json");
            // Metadata is published before any supervisor launch. A crash before
            // publication owns only this empty staging directory.
            let mut job: Job = match host::read_json(&path) {
                Ok(job) => job,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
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
                            return Err(io::Error::other(
                                "unrecognized unpublished management metadata; collection refused",
                            ));
                        }
                        fs::remove_file(temporary.path())?;
                    }
                    fs::remove_dir(entry.path())?;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if job.version != 1
                || job.config.attempt != attempt
                || job.instance != job.config.instance
                || !matches!(job.config.purpose, Purpose::Files { .. })
                || jobs.len() >= MAX_JOBS
            {
                return Err(io::Error::other(
                    "invalid management job identity, role, or count",
                ));
            }
            // HTTP tasks from the old controller no longer exist. Stop and
            // collect their helper before permitting another writer.
            job.closing = true;
            job.released = matches!(recovery, Recovery::Release);
            host::atomic_json(&path, &job)?;
            jobs.insert(attempt, job);
        }
        Ok(Self {
            root: root.to_owned(),
            mode,
            paths,
            assets,
            jobs,
            launches: HashMap::new(),
        })
    }

    fn directory(&self, id: AttemptId) -> PathBuf {
        self.root.join("management").join(id.to_string())
    }
    fn save(&self, job: &Job) -> io::Result<()> {
        host::atomic_json(&self.directory(job.config.attempt).join("job.json"), job)
    }

    pub fn busy(&self, instance: InstanceId) -> bool {
        self.jobs
            .values()
            .any(|job| job.instance == instance && !job.terminated)
    }

    pub fn reservations(&self) -> io::Result<Reservations> {
        self.jobs
            .values()
            .try_fold(Reservations::default(), |sum, job| {
                let runtime = match &job.config.purpose {
                    Purpose::Files { runtime, .. } => runtime.as_ref(),
                    _ => None,
                };
                Ok(sum
                    + Reservations {
                        memory_mib: if job.terminated {
                            0
                        } else {
                            job.config.spec.reserved_memory_mib()?
                        },
                        disk_bytes: staging_bytes(runtime),
                    })
            })
    }

    pub fn start(
        &mut self,
        instance: &Instance,
        request: RequestId,
        worker: &mut Worker,
        all: &[Instance],
    ) -> io::Result<AttemptId> {
        self.start_job(
            instance,
            Boot {
                id: AttemptId::new(),
                request,
                expires_ms: host::unix_millis()? + cell_protocol::copy::DEADLINE_SECS * 1000,
                runtime: self.assets.clone(),
            },
            worker,
            all,
        )
    }

    pub fn start_authorized(
        &mut self,
        instance: &Instance,
        intent: &Intent,
        runtime: Option<supervisor::ManagementRuntime>,
        worker: &mut Worker,
        all: &[Instance],
    ) -> io::Result<AttemptId> {
        intent.validate()?;
        if intent.instance != instance.id
            || intent.source_attempt != instance.attempt
            || intent.desired != Desired::Open
            || host::unix_millis()? >= intent.expires_ms
            || staging_bytes(runtime.as_ref()) > intent.temporary_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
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
    ) -> io::Result<AttemptId> {
        if self.busy(instance.id) || self.jobs.len() >= MAX_JOBS {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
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
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "file management requires confirmed application VM termination",
            ));
        }
        let retained = match instance.spec.runtime {
            Runtime::Firecracker => self
                .root
                .join("instances")
                .join(instance.id.to_string())
                .join("private.ext4")
                .try_exists()?,
            Runtime::Docker => docker::exists(&self.paths.docker()?.socket, instance.id)?,
        };
        if !retained {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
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
        if self.directory(attempt).try_exists()?
            || self
                .root
                .join("attempts")
                .join(attempt.to_string())
                .try_exists()?
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "management identity has prior recovery metadata",
            ));
        }
        let job = Job {
            version: 1,
            instance: instance.id,
            source_attempt: instance.attempt,
            request: boot.request,
            config: SupervisorConfig {
                restricted_context: None,
                template: None,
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
                runtime: self.paths.runtime(instance.spec.runtime)?,
            },
            closing: false,
            released: false,
            terminated: false,
            collected: false,
            error: None,
        };
        supervisor::private_directory(&self.directory(attempt))?;
        self.save(&job)?;
        self.jobs.insert(attempt, job);
        // Poll owns bootstrap from this point; failure or controller loss never
        // discards the reservation or creates a second logical job.
        Ok(attempt)
    }

    pub fn close(&mut self, id: AttemptId, release: bool) -> io::Result<()> {
        let job = self
            .jobs
            .get_mut(&id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "management job not found"))?;
        if job.closing && (!release || job.released) {
            return Ok(());
        }
        job.closing = true;
        job.released |= release;
        host::atomic_json(
            &self
                .root
                .join("management")
                .join(id.to_string())
                .join("job.json"),
            job,
        )
    }

    pub fn state(&self, id: AttemptId) -> io::Result<State> {
        let job = self
            .jobs
            .get(&id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "management job not found"))?;
        if job.collected {
            return Ok(State::Terminated {
                error: job.error.clone(),
            });
        }
        let snapshot = self.snapshot(id)?;
        if !job.closing
            && snapshot
                .is_some_and(|snapshot| matches!(snapshot.observed, ObservedState::Running { .. }))
        {
            return Ok(State::Ready {
                channel: Channel::of(&self.root, &job.config),
                attempt: id,
            });
        }
        Ok(State::Pending)
    }

    fn snapshot(&self, id: AttemptId) -> io::Result<Option<Snapshot>> {
        match host::read_json::<Snapshot>(
            &self
                .root
                .join("attempts")
                .join(id.to_string())
                .join("status.json"),
        ) {
            Ok(snapshot)
                if snapshot.attempt == id && snapshot.schema_version == versions::STATE =>
            {
                Ok(Some(snapshot))
            }
            Ok(_) => Err(io::Error::other(
                "management snapshot identity or version mismatch",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn poll(&mut self, worker: &mut Worker) -> io::Result<()> {
        let ids: Vec<_> = self.jobs.keys().copied().collect();
        let mut failed = None;
        for id in ids {
            if let Err(error) = self.poll_one(id, worker) {
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    pub fn ids(&self) -> Vec<AttemptId> {
        self.jobs.keys().copied().collect()
    }

    pub fn matches(&self, intent: &Intent) -> bool {
        self.jobs.get(&intent.id).is_some_and(|job|job.instance==intent.instance
            && job.source_attempt==intent.source_attempt && job.request==intent.request
            && matches!(job.config.purpose,Purpose::Files{expires_ms,..} if expires_ms==intent.expires_ms))
    }

    fn poll_one(&mut self, id: AttemptId, worker: &mut Worker) -> io::Result<()> {
        let mut job = self
            .jobs
            .remove(&id)
            .ok_or_else(|| io::Error::other("management job disappeared"))?;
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

    fn advance(&mut self, job: &mut Job, worker: &mut Worker) -> io::Result<bool> {
        let id = job.config.attempt;
        let directory = self.root.join("attempts").join(id.to_string());
        let was_terminated = job.terminated;
        let was_closing = job.closing;
        let had_error = job.error.is_some();
        if !job.terminated {
            supervisor::private_directory(&directory)?;
            if !directory.join("supervisor.json").try_exists()? {
                host::atomic_json(&directory.join("supervisor.json"), &job.config)?;
            }
            if job.closing && !directory.join("stop.json").try_exists()? {
                host::atomic_json(
                    &directory.join("stop.json"),
                    &StopIntent {
                        requested_ms: host::unix_millis()?,
                        grace_ms: 0,
                    },
                )?;
            }
            // A missing snapshot is bootstrap, not proof of no launch. A
            // duplicate supervisor must acquire the same claim and observe stop.
            let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
                Ok(snapshot)
                    if snapshot.attempt == id && snapshot.schema_version == versions::STATE =>
                {
                    Some(snapshot)
                }
                Ok(_) => return Err(io::Error::other("invalid file-management snapshot")),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            if let Some(snapshot) = snapshot {
                if matches!(
                    snapshot.observed,
                    ObservedState::Unknown { .. } | ObservedState::Failed { .. }
                ) {
                    if job.error.is_none() {
                        job.error = Some(format!("file-management guest: {:?}", snapshot.observed));
                    }
                    job.closing = true;
                }
                if snapshot.host_boot_id != host::boot_id()?
                    || !host::process_is_live(&snapshot.supervisor)?
                {
                    let dead = snapshot.host_boot_id != host::boot_id()?
                        || match &snapshot.runtime {
                            ProcessState::NotStarted | ProcessState::Exited { .. } => true,
                            ProcessState::Running { process } => {
                                if host::process_is_live(process)? {
                                    host::terminate_process(process)?;
                                    false
                                } else {
                                    true
                                }
                            }
                            ProcessState::Starting => DiskLease::owner_terminated(
                                &self.root,
                                Disk::Instance(job.instance),
                                id,
                            )?,
                        };
                    if dead && service_stopped(job.config.mode, id)? {
                        job.terminated = true;
                        let clean_result = matches!(snapshot.runtime, ProcessState::Exited { .. })
                            && matches!(snapshot.observed, ObservedState::Stopped { .. });
                        if !job.closing || !clean_result {
                            job.error.get_or_insert_with(|| {
                                "file-management supervisor ended without a confirmed clean result".to_owned()
                            });
                        }
                    }
                }
            } else if self
                .launches
                .get(&id)
                .is_none_or(|last| last.elapsed() >= Duration::from_secs(1))
            {
                // Persist the launch marker before the external launcher. Stop
                // recovery can safely retry only the unclaimed bootstrap.
                if !directory.join("launch.intent").try_exists()? {
                    fs::write(
                        directory.join("launch.intent"),
                        b"file-management supervisor bootstrap\n",
                    )?;
                    File::open(directory.join("launch.intent"))?.sync_all()?;
                    File::open(&directory)?.sync_all()?;
                }
                if fault::run_blocked(&self.root, "management_bootstrap", job.request)? {
                    return Ok(false);
                }
                self.launches.insert(id, Instant::now());
                worker.launch_supervisor(id, &job.config.spec)?;
            }
            if !job.terminated && (job.closing != was_closing || job.error.is_some() != had_error) {
                self.save(job)?;
            }
        }
        if job.terminated {
            // This durable proof precedes deleting the supervisor snapshot.
            if !was_terminated && let Err(error) = self.save(job) {
                job.terminated = false;
                return Err(error);
            }
            if directory.try_exists()? {
                fs::remove_dir_all(&directory)?;
            }
            let jail = self.root.join("jails/firecracker").join(id.to_string());
            if jail.try_exists()? {
                fs::remove_dir_all(jail)?;
            }
            if !job.collected {
                job.collected = true;
                if let Err(error) = self.save(job) {
                    job.collected = false;
                    return Err(error);
                }
            }
            if job.released {
                let active = self.directory(id);
                let garbage = self.root.join("management-gc").join(id.to_string());
                if active.try_exists()? {
                    if garbage.try_exists()? {
                        return Err(io::Error::other("management garbage identity collision"));
                    }
                    fs::rename(active, &garbage)?;
                    File::open(self.root.join("management"))?.sync_all()?;
                    File::open(self.root.join("management-gc"))?.sync_all()?;
                }
                if fault::run_blocked(&self.root, "management_gc_renamed", job.request)? {
                    return Ok(false);
                }
                if garbage.try_exists()? {
                    fs::remove_dir_all(garbage)?;
                }
                File::open(self.root.join("management"))?.sync_all()?;
                File::open(self.root.join("management-gc"))?.sync_all()?;
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn service_stopped(mode: RuntimeMode, attempt: AttemptId) -> io::Result<bool> {
    if mode == RuntimeMode::DiagnosticUnjailed {
        return Ok(true);
    }
    let output = Command::new("systemctl")
        .args(["show", "--property=ActiveState", "--value"])
        .arg(attempt.unit_name())
        .output()?;
    Ok(output.status.success()
        && matches!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "inactive" | "failed"
        )
        && !Path::new("/sys/fs/cgroup/system.slice")
            .join(attempt.unit_name())
            .try_exists()?)
}

/// Inspect helper receipts without adopting, stopping, or collecting their execution.
pub(crate) fn recovery_blockers(root: &Path) -> io::Result<Vec<AttemptId>> {
    let mut blocked = Vec::new();
    for directory in crate::recovery::entries(&root.join("management"))? {
        let attempt = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("invalid management directory"))?
            .parse::<AttemptId>()
            .map_err(io::Error::other)?;
        let path = directory.join("job.json");
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                if !crate::recovery::entries(&directory)?.is_empty() {
                    blocked.push(attempt);
                }
                continue;
            }
            Err(error) => return Err(error),
            Ok(_) => crate::recovery::regular(&path)?,
        }
        let job: Job = host::read_json(&path)?;
        if job.version != 1
            || job.config.attempt != attempt
            || job.instance != job.config.instance
            || !matches!(job.config.purpose, Purpose::Files { .. })
        {
            return Err(io::Error::other("invalid management recovery receipt"));
        }
        if !job.terminated || !job.released {
            blocked.push(attempt);
        }
    }
    Ok(blocked)
}
