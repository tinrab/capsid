use std::{
    fmt::Display,
    fs::File,
    path::{Path, PathBuf},
    process, thread,
    time::Duration,
};

use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, Category, ProcessIdentity, RequestId, TransferId, WorkloadId, time::BootId,
};
use serde::Serialize;

const ENABLED: bool = cfg!(feature = "fault-injection");
const HOLD_INTERVAL: Duration = Duration::from_millis(10);
const FAST_RESTART_DELAY_MS: u64 = 10;

const MAX_SELECTION_BYTES: u64 = 32;

// What a reached fault was acting on, recorded under its kind's name.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Record {
    Attempt(AttemptId),

    Transfer(TransferId),

    Request(RequestId),

    Workload(WorkloadId),

    // Scripts read the subject of a held reply under this name.
    Binding(String),
}

#[derive(Serialize)]
struct Reached {
    #[serde(flatten)]
    record: Record,

    process: ProcessIdentity,

    host_boot_id: BootId,
}

pub trait Subject: Display {
    fn record(&self) -> Record;
}

impl Subject for AttemptId {
    fn record(&self) -> Record {
        Record::Attempt(*self)
    }
}

impl Subject for TransferId {
    fn record(&self) -> Record {
        Record::Transfer(*self)
    }
}

impl Subject for RequestId {
    fn record(&self) -> Record {
        Record::Request(*self)
    }
}

impl Subject for WorkloadId {
    fn record(&self) -> Record {
        Record::Workload(*self)
    }
}

struct Fault {
    flag: PathBuf,
}

impl Fault {
    fn armed(root: &Path, name: &str) -> Result<Option<Self>> {
        if !ENABLED {
            return Ok(None);
        }

        let flag = root.fault(name);
        Ok(flag.try_exists()?.then_some(Self { flag }))
    }

    fn selected(
        root: &Path,
        name: &str,
        subject: &(impl Display + ?Sized),
    ) -> Result<Option<Self>> {
        if let Some(fault) = Self::armed(root, name)? {
            return Ok(Some(fault));
        }

        Self::armed(root, &format!("{name}-{subject}"))
    }

    fn reached(&self) -> PathBuf {
        self.flag.with_extension("reached")
    }

    fn reach(&self, record: Record) -> Result<()> {
        let reached = Reached {
            record,
            process: capsid_host::process_identity(process::id())?,
            host_boot_id: capsid_host::boot_id()?,
        };
        Ok(capsid_host::atomic_json(&self.reached(), &reached)?)
    }

    fn reach_once(&self, record: Record) -> Result<()> {
        if self.reached().try_exists()? {
            return Ok(());
        }

        self.reach(record)
    }

    fn hold(&self) -> Result<()> {
        while self.flag.try_exists()? {
            thread::sleep(HOLD_INTERVAL);
        }
        Ok(())
    }

    fn holds_reply(&self) -> Result<bool> {
        Ok(self.flag.with_extension("hold").try_exists()?)
    }
}

fn inject(
    root: &Path,
    name: &str,
    record: Record,
    category: Category,
    reason: &'static str,
) -> Result<()> {
    if let Some(fault) = Fault::armed(root, name)? {
        fault.reach(record)?;
        return Err(Error::new(category, reason));
    }
    Ok(())
}

pub fn point<S: Subject>(root: &Path, name: &str, subject: S) -> Result<()> {
    if let Some(fault) = Fault::selected(root, name, &subject)? {
        fault.reach(subject.record())?;
        fault.hold()?;
    }
    Ok(())
}

pub fn run_blocked(root: &Path, name: &str, request: RequestId) -> Result<bool> {
    let Some(fault) = Fault::selected(root, name, &request)? else {
        return Ok(false);
    };
    fault.reach_once(request.record())?;
    Ok(true)
}

pub fn admit(root: &Path, attempt: AttemptId) -> Result<()> {
    inject(
        root,
        "worker_admission_failed",
        attempt.record(),
        Category::Internal,
        "injected admission failure before any allocation",
    )?;
    inject(
        root,
        "worker_admission_busy",
        attempt.record(),
        Category::Busy,
        "injected admission capacity pressure",
    )
}

pub fn reservation(root: &Path, attempt: AttemptId) -> Result<()> {
    inject(
        root,
        "attempt_reservation_failed",
        attempt.record(),
        Category::Internal,
        "injected attempt reservation failure after the instance commit",
    )
}

pub fn restart_capacity(root: &Path, attempt: AttemptId) -> Result<()> {
    inject(
        root,
        "restart_capacity_busy",
        attempt.record(),
        Category::Busy,
        "injected restart capacity pressure",
    )
}

pub fn service_capacity(root: &Path, request: RequestId) -> Result<()> {
    inject(
        root,
        "service_capacity_busy",
        request.record(),
        Category::Busy,
        "injected service capacity pressure",
    )
}

pub fn restart_delay(root: &Path, normal_ms: u64) -> u64 {
    if matches!(Fault::armed(root, "restart_fast_backoff"), Ok(Some(_))) {
        FAST_RESTART_DELAY_MS
    } else {
        normal_ms
    }
}

pub async fn reply(root: &Path, name: &str, subject: &(impl Display + ?Sized)) -> Result<()> {
    if !ENABLED || !hold_reply(root, name, subject.to_string()).await? {
        return Ok(());
    }

    Err(Error::internal(
        "injected lost response after owner side effect",
    ))
}

pub async fn delay_reply(root: &Path, name: &str, subject: &(impl Display + ?Sized)) -> Result<()> {
    if !ENABLED {
        return Ok(());
    }

    hold_reply(root, name, subject.to_string()).await.map(drop)
}

async fn hold_reply(root: &Path, name: &str, binding: String) -> Result<bool> {
    let (root, name) = (root.to_owned(), name.to_owned());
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
    .await?
}

pub async fn reject_egress_launch(root: &Path, attempt: AttemptId) -> Result<()> {
    if !ENABLED {
        return Ok(());
    }

    let root = root.to_owned();
    tokio::task::spawn_blocking(move || {
        let Some(fault) = Fault::armed(&root, "egress_launch_rejected")? else {
            return Ok(());
        };
        let selection =
            capsid_protocol::read_bounded(File::open(&fault.flag)?, MAX_SELECTION_BYTES)?;
        let code = match selection.as_slice() {
            b"permission_denied\n" => Category::PermissionDenied,
            b"quota_exceeded\n" => Category::QuotaExceeded,
            _ => {
                return Err(Error::invalid("invalid rejection fault selection"));
            }
        };
        fault.reach(attempt.record())?;
        Err(Error::new(
            code,
            "REJECTION_CANARY: raw controller diagnostic must not be persisted",
        ))
    })
    .await?
}
