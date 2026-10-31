//! Independent lifetime authority for the complete preparation worker tree.

use std::{
    collections::BTreeSet,
    env,
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::Duration,
};

use cell_image::failure::{FailureCategory, ImageFailure};
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, WaitOptions};
use serde::{Deserialize, Serialize};

use super::{
    PreparationId,
    executor::{self, Config, FormatterState, Snapshot},
};
use crate::{
    domain::{AttemptId, ProcessIdentity},
    host, recovery,
    supervisor::{ProcessState, RuntimeMode},
};

const PIPELINE_SECONDS: u64 = 300;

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
    host_boot_id: String,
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

fn uptime_ms() -> io::Result<u64> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let value = i128::from(now.tv_sec) * 1000 + i128::from(now.tv_nsec) / 1_000_000;
    u64::try_from(value).map_err(io::Error::other)
}

fn pid(value: u32) -> io::Result<Pid> {
    Pid::from_raw(i32::try_from(value).map_err(io::Error::other)?)
        .ok_or_else(|| io::Error::other("invalid preparation child PID"))
}

fn signal(result: rustix::io::Result<()>) -> io::Result<()> {
    match result {
        Ok(()) | Err(rustix::io::Errno::SRCH) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn failure(category: FailureCategory, reason: &str) -> Outcome {
    Outcome::Failed {
        failure: ImageFailure::new(category, reason),
    }
}

/// Run the controller-independent preparation lifetime guard.
pub fn run(root: &Path, id: PreparationId) -> io::Result<()> {
    let deadline_uptime_ms = uptime_ms()?
        .checked_add(PIPELINE_SECONDS * 1000)
        .ok_or_else(|| io::Error::other("preparation deadline overflow"))?;
    let directory = executor::directory(root, id);
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("supervisor.lock"))?;
    lock.try_lock().map_err(io::Error::other)?;
    let config: Config = host::read_json(&directory.join("config.json"))?;
    if config.storage_version != 1
        || config.id != id
        || config.host_boot_id != host::boot_id()?
        || directory.join("status.json").exists()
        || directory.join("guard.json").exists()
    {
        return Err(io::Error::other(
            "preparation guard identity is stale or already claimed",
        ));
    }
    if config.mode == RuntimeMode::DiagnosticUnjailed {
        host::detach_supervisor_session()?;
    }
    // This process owns only this worker tree. Orphaned grandchildren become
    // waitable children here, including descendants that leave the worker group.
    rustix::process::set_child_subreaper(Some(rustix::process::getpid()))?;
    let mut record = Record {
        schema_version: 1,
        id,
        attempt: config.attempt,
        host_boot_id: config.host_boot_id,
        owner: host::process_identity(std::process::id())?,
        worker: None,
        deadline_uptime_ms,
        outcome: None,
    };
    let path = directory.join("guard.json");
    host::atomic_json(&path, &record)?;
    let child = Command::new(env::current_exe()?)
        .args(["internal", "prepare-image-worker"])
        .arg("--state-dir")
        .arg(root)
        .arg("--id")
        .arg(id.to_string())
        .arg("--owner-pid")
        .arg(record.owner.pid.to_string())
        .arg("--owner-start-ticks")
        .arg(record.owner.start_ticks.to_string())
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
            return host::atomic_json(&path, &record);
        }
    };
    let worker_pid = pid(child.id())?;
    let execution = (|| -> io::Result<bool> {
        record.worker = Some(host::process_identity(child.id())?);
        host::atomic_json(&path, &record)?;
        if uptime_ms()? >= record.deadline_uptime_ms {
            return Ok(true);
        }
        child
            .stdin
            .take()
            .ok_or_else(|| io::Error::other("missing preparation start pipe"))?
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
            thread::sleep(Duration::from_millis(20));
        }
    })();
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
            failure: ImageFailure::from_io(&error, FailureCategory::Interrupted),
        },
    });
    host::atomic_json(&path, &record)
}

fn terminate_tree(worker: Pid) -> io::Result<Option<i32>> {
    signal(rustix::process::kill_process_group(worker, Signal::KILL))?;
    signal(rustix::process::kill_process(worker, Signal::KILL))?;
    let mut worker_code = None;
    loop {
        // Nobody else in this guard waits on these children. Unreaped child
        // PIDs cannot be recycled between this enumeration and signalling.
        let mut children = BTreeSet::new();
        for task in fs::read_dir("/proc/self/task")? {
            let path = task?.path().join("children");
            let data = match fs::read_to_string(path) {
                Ok(data) => data,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            for value in data.split_whitespace() {
                children.insert(value.parse::<u32>().map_err(io::Error::other)?);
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
        thread::sleep(Duration::from_millis(20));
    }
}

/// Establish the worker session and wait for the guard's durable authorization.
pub(crate) fn authorize_worker(
    root: &Path,
    id: PreparationId,
    owner: &ProcessIdentity,
) -> io::Result<AttemptId> {
    rustix::process::set_parent_process_death_signal(Some(Signal::KILL))?;
    if rustix::process::getppid().map(|pid| pid.as_raw_pid() as u32) != Some(owner.pid)
        || !host::process_is_live(owner)?
    {
        return Err(io::Error::other("preparation lifetime guard changed"));
    }
    host::detach_supervisor_session()?;
    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    let record: Record = host::read_json(&executor::directory(root, id).join("guard.json"))?;
    if token != *b"G"
        || record.schema_version != 1
        || record.id != id
        || record.host_boot_id != host::boot_id()?
        || record.owner != *owner
        || record.worker.as_ref() != Some(&host::process_identity(std::process::id())?)
        || record.outcome.is_some()
        || uptime_ms()? >= record.deadline_uptime_ms
    {
        return Err(io::Error::other(
            "preparation worker is not authorized by its lifetime guard",
        ));
    }
    Ok(record.attempt)
}

pub(crate) fn observe(
    root: &Path,
    id: PreparationId,
    attempt: AttemptId,
    boot: &str,
) -> io::Result<Option<Observation>> {
    let directory = executor::directory(root, id);
    let read = || -> io::Result<Record> { host::read_json(&directory.join("guard.json")) };
    let validate = |record: &Record| -> io::Result<()> {
        if record.schema_version != 1 || record.id != id || record.attempt != attempt {
            return Err(io::Error::other(
                "preparation lifetime receipt identity or version mismatch",
            ));
        }
        Ok(())
    };
    let read_snapshot = || -> io::Result<Option<Snapshot>> {
        match host::read_json::<Snapshot>(&directory.join("status.json")) {
            Ok(snapshot) if snapshot.id == id && snapshot.attempt == attempt => Ok(Some(snapshot)),
            Ok(_) => Err(io::Error::other(
                "preparation worker snapshot identity mismatch",
            )),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    };
    let mut record = match read() {
        Ok(record) => record,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    validate(&record)?;
    if record.host_boot_id != boot {
        return Ok(Some(Observation::Terminated {
            snapshot: read_snapshot()?,
            outcome: failure(
                FailureCategory::Interrupted,
                "host reboot interrupted image preparation",
            ),
        }));
    }
    if host::process_is_live(&record.owner)? {
        return Ok(Some(Observation::Active {
            snapshot: read_snapshot()?,
        }));
    }
    // A dead sole writer cannot publish another receipt. Read its final value
    // after proving death rather than acting on a potentially stale snapshot.
    let final_record = read()?;
    if final_record.owner != record.owner || final_record.host_boot_id != record.host_boot_id {
        return Err(io::Error::other(
            "preparation lifetime receipt changed owners",
        ));
    }
    record = final_record;
    validate(&record)?;
    let snapshot = read_snapshot()?;
    if let Some(snapshot) = &snapshot
        && (record.worker.as_ref() != Some(&snapshot.supervisor) || snapshot.host_boot_id != boot)
    {
        return Err(io::Error::other(
            "preparation guard and worker identities disagree",
        ));
    }
    if let Some(outcome) = record.outcome {
        return Ok(Some(Observation::Terminated { snapshot, outcome }));
    }
    if let Some(worker) = &record.worker {
        host::terminate_process(worker)?;
        if !host::process_is_live(worker)? {
            // Freeze the writer's final child receipts before terminating them.
            if let Some(latest) = read_snapshot()? {
                if latest.supervisor != *worker {
                    return Err(io::Error::other("preparation worker changed"));
                }
                if let FormatterState::Running { process } = &latest.formatter {
                    host::terminate_process(process)?;
                }
                if let ProcessState::Running { process } = &latest.runtime {
                    host::terminate_process(process)?;
                }
            }
        }
    }
    Ok(Some(Observation::Unknown {
        snapshot,
        reason: "preparation lifetime guard disappeared without confirming descendant termination"
            .to_owned(),
    }))
}

/// Passive inspection: unlike reconciliation's observe(), this never signals a process.
pub(crate) fn recovery_blockers(root: &Path) -> io::Result<Vec<(PreparationId, String)>> {
    let mut blocked = Vec::new();
    let boot = host::boot_id()?;
    for directory in recovery::entries(&root.join("preparations"))? {
        let metadata = fs::symlink_metadata(&directory)?;
        if !metadata.is_dir() {
            return Err(io::Error::other("preparation path is not a directory"));
        }
        let id = directory
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| io::Error::other("invalid preparation directory"))?
            .parse::<PreparationId>()
            .map_err(io::Error::other)?;
        let path = directory.join("guard.json");
        if !path.try_exists()? {
            blocked.push((id, "preparation has no lifetime receipt".to_owned()));
            continue;
        }
        recovery::regular(&path)?;
        let mut record: Record = host::read_json(&path)?;
        if record.schema_version != 1 || record.id != id {
            return Err(io::Error::other(
                "preparation receipt identity or version mismatch",
            ));
        }
        if record.host_boot_id != boot {
            continue;
        }
        if host::process_is_live(&record.owner)? {
            blocked.push((id, "preparation guard is alive".to_owned()));
            continue;
        }
        let final_record: Record = host::read_json(&path)?;
        if final_record.schema_version != 1
            || final_record.id != id
            || final_record.attempt != record.attempt
            || final_record.owner != record.owner
            || final_record.host_boot_id != record.host_boot_id
        {
            return Err(io::Error::other(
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
