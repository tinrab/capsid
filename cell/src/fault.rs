use std::{
    fmt::Display,
    io,
    path::{Path, PathBuf},
    process, thread,
    time::Duration,
};

use serde::Serialize;

#[cfg(feature = "fault-injection")]
use crate::error::{Category, Error};
use crate::{
    domain::{AttemptId, ProcessIdentity, RequestId, TransferId, WorkloadId},
    host,
};

const ENABLED: bool = cfg!(feature = "fault-injection");
const HOLD_INTERVAL: Duration = Duration::from_millis(10);
const FAST_RESTART_DELAY_MS: u64 = 10;

#[cfg(feature = "fault-injection")]
const MAX_SELECTION_BYTES: u64 = 32;

// What a reached fault was acting on, recorded under its kind's name.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Record {
    Attempt(String),

    Transfer(String),

    RequestId(String),

    Workload(String),

    Binding(String),
}

#[derive(Serialize)]
struct Reached {
    #[serde(flatten)]
    record: Record,

    process: ProcessIdentity,

    host_boot_id: String,
}

pub(crate) trait Subject: Display {
    fn record(&self) -> Record;
}

impl Subject for AttemptId {
    fn record(&self) -> Record {
        Record::Attempt(self.to_string())
    }
}

impl Subject for TransferId {
    fn record(&self) -> Record {
        Record::Transfer(self.to_string())
    }
}

impl Subject for RequestId {
    fn record(&self) -> Record {
        Record::RequestId(self.to_string())
    }
}

impl Subject for WorkloadId {
    fn record(&self) -> Record {
        Record::Workload(self.to_string())
    }
}

struct Fault {
    flag: PathBuf,
}

impl Fault {
    fn armed(root: &Path, name: &str) -> io::Result<Option<Self>> {
        if !ENABLED {
            return Ok(None);
        }

        let flag = root.join("faults").join(name);
        Ok(flag.try_exists()?.then_some(Self { flag }))
    }

    fn selected(root: &Path, name: &str, subject: &impl Display) -> io::Result<Option<Self>> {
        if let Some(fault) = Self::armed(root, name)? {
            return Ok(Some(fault));
        }

        Self::armed(root, &format!("{name}-{subject}"))
    }

    fn reached(&self) -> PathBuf {
        self.flag.with_extension("reached")
    }

    fn reach(&self, record: Record) -> io::Result<()> {
        let reached = Reached {
            record,
            process: host::process_identity(process::id())?,
            host_boot_id: host::boot_id()?,
        };
        host::atomic_json(&self.reached(), &reached)
    }

    fn reach_once(&self, record: Record) -> io::Result<()> {
        if self.reached().try_exists()? {
            return Ok(());
        }

        self.reach(record)
    }

    fn hold(&self) -> io::Result<()> {
        while self.flag.try_exists()? {
            thread::sleep(HOLD_INTERVAL);
        }
        Ok(())
    }

    fn holds_reply(&self) -> io::Result<bool> {
        self.flag.with_extension("hold").try_exists()
    }
}

fn inject(
    root: &Path,
    name: &str,
    record: Record,
    kind: io::ErrorKind,
    reason: &'static str,
) -> io::Result<()> {
    if let Some(fault) = Fault::armed(root, name)? {
        fault.reach(record)?;
        return Err(io::Error::new(kind, reason));
    }
    Ok(())
}

pub(crate) fn point<S: Subject>(root: &Path, name: &str, subject: S) -> io::Result<()> {
    for selector in [name.to_owned(), format!("{name}-{subject}")] {
        if let Some(fault) = Fault::armed(root, &selector)? {
            fault.reach(subject.record())?;
            fault.hold()?;
        }
    }
    Ok(())
}

pub(crate) fn run_blocked(root: &Path, name: &str, request: RequestId) -> io::Result<bool> {
    let Some(fault) = Fault::selected(root, name, &request)? else {
        return Ok(false);
    };
    fault.reach_once(request.record())?;
    Ok(true)
}

pub(crate) fn admit(root: &Path, attempt: AttemptId) -> io::Result<()> {
    inject(
        root,
        "worker_admission_failed",
        attempt.record(),
        io::ErrorKind::Other,
        "injected admission failure before any allocation",
    )?;
    inject(
        root,
        "worker_admission_busy",
        attempt.record(),
        io::ErrorKind::WouldBlock,
        "injected admission capacity pressure",
    )
}

pub(crate) fn restart_capacity(root: &Path, attempt: AttemptId) -> io::Result<()> {
    inject(
        root,
        "restart_capacity_busy",
        attempt.record(),
        io::ErrorKind::WouldBlock,
        "injected restart capacity pressure",
    )
}

pub(crate) fn service_capacity(root: &Path, request: RequestId) -> io::Result<()> {
    inject(
        root,
        "service_capacity_busy",
        request.record(),
        io::ErrorKind::WouldBlock,
        "injected service capacity pressure",
    )
}

pub(crate) fn restart_delay(root: &Path, normal_ms: u64) -> u64 {
    if matches!(Fault::armed(root, "restart_fast_backoff"), Ok(Some(_))) {
        FAST_RESTART_DELAY_MS
    } else {
        normal_ms
    }
}

pub(crate) async fn reply(root: &Path, name: &str, binding: &str) -> io::Result<()> {
    if !ENABLED || !hold_reply(root, name, binding).await? {
        return Ok(());
    }

    Err(io::Error::new(
        io::ErrorKind::ConnectionReset,
        "injected lost response after owner side effect",
    ))
}

#[cfg(feature = "fault-injection")]
pub(crate) async fn delay_reply(root: &Path, name: &str, binding: &str) -> io::Result<()> {
    hold_reply(root, name, binding).await.map(drop)
}

async fn hold_reply(root: &Path, name: &str, binding: &str) -> io::Result<bool> {
    let (root, name, binding) = (root.to_owned(), name.to_owned(), binding.to_owned());
    tokio::task::spawn_blocking(move || {
        let Some(fault) = Fault::selected(&root, &name, &binding)? else {
            return Ok(false);
        };
        fault.reach_once(Record::Binding(binding.clone()))?;
        if fault.holds_reply()? {
            fault.hold()?;
        }
        Ok(true)
    })
    .await
    .map_err(io::Error::other)?
}

#[cfg(feature = "fault-injection")]
pub(crate) async fn reject_egress_launch(root: &Path, attempt: AttemptId) -> io::Result<()> {
    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let Some(fault) = Fault::armed(&root, "egress_launch_rejected")? else {
            return Ok(());
        };
        let selection =
            cell_protocol::read_bounded(std::fs::File::open(&fault.flag)?, MAX_SELECTION_BYTES)?;
        let code = match selection.as_slice() {
            b"permission_denied\n" => Category::PermissionDenied,
            b"quota_exceeded\n" => Category::QuotaExceeded,
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid rejection fault selection",
                ));
            }
        };
        fault.reach(attempt.record())?;
        Err(Error::new(
            code,
            "REJECTION_CANARY: raw controller diagnostic must not be persisted",
        )
        .into())
    })
    .await
    .map_err(io::Error::other)?
}
