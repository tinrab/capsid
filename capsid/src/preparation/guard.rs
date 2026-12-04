use std::{
    collections::BTreeSet,
    fs,
    io::{self, Read, Write},
    path::Path,
    process::{Child, Stdio},
    thread,
    time::Duration,
};

use capsid_host::{IgnoreNotFound, PreparationDir, StateLayout};
use capsid_model::{AttemptId, ProcessIdentity, RuntimeMode, time::BootId, versions};
use capsid_protocol::image::{FailureCategory, ImageFailure};
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, WaitOptions};
use serde::{Deserialize, Serialize};

use super::{
    PreparationId,
    executor::{Config, FormatterState, Snapshot},
};
use capsid_error::{Error, Result};
use capsid_task::{Invocation, Task};
use crate::recovery;
use capsid_attempt::ProcessState;

const PIPELINE_SECONDS: u64 = 300;
const WATCH_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Outcome {
    WorkerFinished { code: Option<i32> },
    Failed { failure: ImageFailure },
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Record {
    schema_version: u32,
    id: PreparationId,
    attempt: AttemptId,
    host_boot_id: BootId,
    pub owner: ProcessIdentity,
    pub worker: Option<ProcessIdentity>,
    deadline_uptime_ms: u64,
    pub outcome: Option<Outcome>,
}

pub(crate) enum Observation {
    Active {
        snapshot: Option<Snapshot>,
    },
    Terminated {
        snapshot: Option<Snapshot>,
        outcome: Outcome,
    },
    Unknown {
        snapshot: Option<Snapshot>,
        reason: String,
    },
}

fn uptime_ms() -> Result<u64> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let value = i128::from(now.tv_sec) * 1000 + i128::from(now.tv_nsec) / 1_000_000;
    Ok(u64::try_from(value)?)
}

fn pid(value: u32) -> Result<Pid> {
    Pid::from_raw(i32::try_from(value)?)
        .ok_or_else(|| Error::internal("invalid preparation child PID"))
}

fn signal(result: rustix::io::Result<()>) -> Result<()> {
    match result {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// Starts the worker and waits for it to exit. Returns whether the deadline
// expired first.
fn watch(record: &mut Record, path: &Path, child: &mut Child, worker_pid: Pid) -> Result<bool> {
    record.worker = Some(capsid_host::process_identity(child.id())?);
    capsid_host::atomic_json(path, record)?;
    if uptime_ms()? >= record.deadline_uptime_ms {
        return Ok(true);
    }

    child
        .stdin
        .take()
        .ok_or_else(|| Error::internal("missing preparation start pipe"))?
        .write_all(b"G")?;
    loop {
        if uptime_ms()? >= record.deadline_uptime_ms {
            return Ok(true);
        }

        // Observe exit without reaping: the worker PID must remain owned
        // until its private process group has been signalled.
        if rustix::process::waitid(
            WaitId::Pid(worker_pid),
            WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
        )?
        .is_some()
        {
            return Ok(false);
        }

        thread::sleep(WATCH_INTERVAL);
    }
}

fn failure(category: FailureCategory, reason: &str) -> Outcome {
    Outcome::Failed {
        failure: ImageFailure::new(category, reason),
    }
}

pub(crate) fn run(root: &Path, id: PreparationId) -> Result<()> {
    let deadline_uptime_ms = uptime_ms()?
        .checked_add(PIPELINE_SECONDS * 1000)
        .ok_or_else(|| Error::internal("preparation deadline overflow"))?;
    let directory = root.preparation(id);
    let _lock = capsid_host::try_lock_file(&directory.lock())?
        .ok_or_else(|| Error::busy("image preparation is already supervised"))?;
    let config: Config = capsid_host::read_json(&directory.config())?;
    if config.storage_version != versions::PREPARATION_STORAGE
        || config.id != id
        || config.host_boot_id != capsid_host::boot_id()?
        || directory.status().exists()
        || directory.guard().exists()
    {
        return Err(Error::internal(
            "preparation guard identity is stale or already claimed",
        ));
    }

    if config.mode == RuntimeMode::DiagnosticUnjailed {
        capsid_host::detach_supervisor_session()?;
    }

    // This process owns only this worker tree. Orphaned grandchildren become
    // waitable children here, including descendants that leave the worker group.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid()))?;
    let mut record = Record {
        schema_version: versions::PREPARATION_GUARD,
        id,
        attempt: config.attempt,
        host_boot_id: config.host_boot_id,
        owner: capsid_host::process_identity(std::process::id())?,
        worker: None,
        deadline_uptime_ms,
        outcome: None,
    };
    let path = directory.guard();
    capsid_host::atomic_json(&path, &record)?;
    let child = Invocation::new(
        root,
        Task::PrepareImageWorker {
            id,
            owner: record.owner.clone(),
        },
    )
    .reexec()
    .stdin(Stdio::piped())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .spawn();
    let mut child = match child {
        Ok(child) => child,
        Err(error) => {
            record.outcome = Some(Outcome::Failed {
                failure: ImageFailure::from_io(&error, FailureCategory::Interrupted),
            });
            return Ok(capsid_host::atomic_json(&path, &record)?);
        }
    };
    let worker_pid = pid(child.id())?;
    let execution = watch(&mut record, &path, &mut child, worker_pid);
    // No blocking root-filesystem writes precede termination after expiry.
    // Keep the worker unreaped until signalling its group to prevent PID reuse.
    let code = terminate_tree(worker_pid)?;
    let expired = uptime_ms()? >= record.deadline_uptime_ms;
    record.outcome = Some(match (execution, expired) {
        (_, true) | (Ok(true), false) => failure(
            FailureCategory::DeadlineExceeded,
            "total image preparation deadline expired",
        ),
        (Ok(false), false) => Outcome::WorkerFinished { code },
        (Err(error), false) => Outcome::Failed {
            failure: error.failure(FailureCategory::Interrupted),
        },
    });
    Ok(capsid_host::atomic_json(&path, &record)?)
}

fn terminate_tree(worker: Pid) -> Result<Option<i32>> {
    signal(rustix::process::kill_process_group(worker, Signal::KILL))?;
    signal(rustix::process::kill_process(worker, Signal::KILL))?;
    let mut worker_code = None;
    loop {
        // Nobody else in this guard waits on these children. Unreaped child
        // PIDs cannot be recycled between this enumeration and signalling.
        let mut children = BTreeSet::new();
        for task in fs::read_dir("/proc/self/task")? {
            let path = task?.path().join("children");
            let Some(data) = fs::read_to_string(path).ignore_not_found()? else {
                continue;
            };
            for value in data.split_whitespace() {
                children.insert(value.parse::<u32>().map_err(|error| {
                    Error::internal("malformed process child list").with_source(error)
                })?);
            }
        }

        for child in children {
            signal(rustix::process::kill_process(pid(child)?, Signal::KILL))?;
        }

        loop {
            match rustix::process::wait(WaitOptions::NOHANG) {
                Ok(Some((child, status))) => {
                    if child == worker {
                        worker_code = status.exit_status();
                    }
                }
                Ok(None) => break,
                Err(rustix::io::Errno::INTR) => continue,
                Err(rustix::io::Errno::CHILD) => return Ok(worker_code),
                Err(error) => return Err(error.into()),
            }
        }

        thread::sleep(WATCH_INTERVAL);
    }
}

pub(crate) fn authorize_worker(
    root: &Path,
    id: PreparationId,
    owner: &ProcessIdentity,
) -> Result<AttemptId> {
    rustix::process::set_parent_process_death_signal(Some(Signal::KILL))?;
    if rustix::process::getppid().map(|pid| pid.as_raw_pid() as u32) != Some(owner.pid)
        || !capsid_host::process_is_live(owner)?
    {
        return Err(Error::internal("preparation lifetime guard changed"));
    }

    capsid_host::detach_supervisor_session()?;
    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    let record: Record = capsid_host::read_json(&root.preparation(id).guard())?;
    if token != *b"G"
        || record.schema_version != versions::PREPARATION_GUARD
        || record.id != id
        || record.host_boot_id != capsid_host::boot_id()?
        || record.owner != *owner
        || record.worker.as_ref() != Some(&capsid_host::process_identity(std::process::id())?)
        || record.outcome.is_some()
        || uptime_ms()? >= record.deadline_uptime_ms
    {
        return Err(Error::internal(
            "preparation worker is not authorized by its lifetime guard",
        ));
    }
    Ok(record.attempt)
}

pub(crate) fn observe(
    root: &Path,
    id: PreparationId,
    attempt: AttemptId,
    boot: &BootId,
) -> Result<Option<Observation>> {
    let receipts = Receipts {
        directory: root.preparation(id),
        id,
        attempt,
    };
    let Some(record) = receipts.record_if_present()? else {
        return Ok(None);
    };
    if record.host_boot_id != *boot {
        return Ok(Some(Observation::Terminated {
            snapshot: receipts.snapshot()?,
            outcome: failure(
                FailureCategory::Interrupted,
                "host reboot interrupted image preparation",
            ),
        }));
    }

    if capsid_host::process_is_live(&record.owner)? {
        return Ok(Some(Observation::Active {
            snapshot: receipts.snapshot()?,
        }));
    }

    // A dead sole writer cannot publish another receipt. Read its final value
    // after proving death rather than acting on a potentially stale snapshot.
    let final_record = receipts.record()?;
    if final_record.owner != record.owner || final_record.host_boot_id != record.host_boot_id {
        return Err(Error::internal(
            "preparation lifetime receipt changed owners",
        ));
    }

    let record = final_record;
    let snapshot = receipts.snapshot()?;
    if let Some(snapshot) = &snapshot
        && (record.worker.as_ref() != Some(&snapshot.supervisor) || snapshot.host_boot_id != *boot)
    {
        return Err(Error::internal(
            "preparation guard and worker identities disagree",
        ));
    }

    if let Some(outcome) = record.outcome {
        return Ok(Some(Observation::Terminated { snapshot, outcome }));
    }

    if let Some(worker) = &record.worker {
        receipts.terminate_worker(worker)?;
    }
    Ok(Some(Observation::Unknown {
        snapshot,
        reason: "preparation lifetime guard disappeared without confirming descendant termination"
            .to_owned(),
    }))
}

struct Receipts {
    directory: PreparationDir,
    id: PreparationId,
    attempt: AttemptId,
}

impl Receipts {
    fn record_if_present(&self) -> Result<Option<Record>> {
        let Some(record) = capsid_host::read_json_optional::<Record>(&self.directory.guard())?
        else {
            return Ok(None);
        };
        self.validate(&record)?;
        Ok(Some(record))
    }

    fn record(&self) -> Result<Record> {
        let record = capsid_host::read_json(&self.directory.guard())?;
        self.validate(&record)?;
        Ok(record)
    }

    fn validate(&self, record: &Record) -> Result<()> {
        if record.schema_version != versions::PREPARATION_GUARD
            || record.id != self.id
            || record.attempt != self.attempt
        {
            return Err(Error::internal(
                "preparation lifetime receipt identity or version mismatch",
            ));
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Option<Snapshot>> {
        match capsid_host::read_json_optional::<Snapshot>(&self.directory.status())? {
            Some(snapshot) if snapshot.id == self.id && snapshot.attempt == self.attempt => {
                Ok(Some(snapshot))
            }
            Some(_) => Err(Error::internal(
                "preparation worker snapshot identity mismatch",
            )),
            None => Ok(None),
        }
    }

    fn terminate_worker(&self, worker: &ProcessIdentity) -> Result<()> {
        capsid_host::terminate_process(worker)?;
        if capsid_host::process_is_live(worker)? {
            return Ok(());
        }

        // Freeze the writer's final child receipts before terminating them.
        let Some(latest) = self.snapshot()? else {
            return Ok(());
        };
        if latest.supervisor != *worker {
            return Err(Error::internal("preparation worker changed"));
        }

        if let FormatterState::Running { process } = &latest.formatter {
            capsid_host::terminate_process(process)?;
        }

        if let ProcessState::Running { process } = &latest.runtime {
            capsid_host::terminate_process(process)?;
        }
        Ok(())
    }
}

pub(crate) fn recovery_blockers(root: &Path) -> Result<Vec<(PreparationId, String)>> {
    let mut blocked = Vec::new();
    let boot = capsid_host::boot_id()?;
    for directory in capsid_host::sorted_entries(&root.preparations())? {
        let metadata = fs::symlink_metadata(&directory)?;
        if !metadata.is_dir() {
            return Err(Error::internal("preparation path is not a directory"));
        }

        let id = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| Error::internal("invalid preparation directory"))?
            .parse::<PreparationId>()?;
        let path = root.preparation(id).guard();
        if !path.try_exists()? {
            blocked.push((id, "preparation has no lifetime receipt".to_owned()));
            continue;
        }

        capsid_host::require_regular_file(&path)?;
        let mut record: Record = capsid_host::read_json(&path)?;
        if record.schema_version != versions::PREPARATION_GUARD || record.id != id {
            return Err(Error::internal(
                "preparation receipt identity or version mismatch",
            ));
        }

        if record.host_boot_id != boot {
            continue;
        }

        if capsid_host::process_is_live(&record.owner)? {
            blocked.push((id, "preparation guard is alive".to_owned()));
            continue;
        }

        let final_record: Record = capsid_host::read_json(&path)?;
        if final_record.schema_version != versions::PREPARATION_GUARD
            || final_record.id != id
            || final_record.attempt != record.attempt
            || final_record.owner != record.owner
            || final_record.host_boot_id != record.host_boot_id
        {
            return Err(Error::internal(
                "preparation receipt changed owners during inspection",
            ));
        }

        record = final_record;
        if record.outcome.is_none() {
            blocked.push((
                id,
                "preparation guard did not confirm descendant termination".to_owned(),
            ));
        }
    }
    Ok(blocked)
}
