use std::{
    fmt::Display,
    fs::{self, File},
    path::PathBuf,
    str, thread,
    time::Duration,
};

use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{AttemptId, RequestId, TransferId, WorkloadId, time::UnixMillis};
use serde::Serialize;
use tokio::task;

const ENABLED: bool = cfg!(feature = "fault-injection");

const HOLD_INTERVAL: Duration = Duration::from_millis(10);

const FAST_RESTART_DELAY: Duration = Duration::from_millis(10);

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

    process: ProcessOnBoot,
}

pub trait Subject: Display {
    fn record(&self) -> Record;
}

macro_rules! subjects {
    ($($id:ty => $variant:ident),+ $(,)?) => {$(
        impl Subject for $id {
            fn record(&self) -> Record {
                Record::$variant(*self)
            }
        }
    )+};
}

subjects!(
    AttemptId => Attempt,
    TransferId => Transfer,
    RequestId => Request,
    WorkloadId => Workload,
);

struct Fault {
    flag: PathBuf,
}

impl Fault {
    fn armed(root: &StateRoot, name: &str) -> Result<Option<Self>> {
        if !ENABLED {
            return Ok(None);
        }

        let flag = root.fault(name);
        Ok(flag.try_exists()?.then_some(Self { flag }))
    }

    fn selected(
        root: &StateRoot,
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
            process: ProcessOnBoot::current()?,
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
    root: &StateRoot,
    name: &str,
    record: Record,
    category: Category,
    reason: &'static str,
) -> Result<()> {
    if let Some(fault) = Fault::armed(root, name)? {
        fault.reach(record)?;
        return Err(Error::failure(category, reason));
    }
    Ok(())
}

pub fn point<S: Subject>(root: &StateRoot, name: &str, subject: S) -> Result<()> {
    if let Some(fault) = Fault::selected(root, name, &subject)? {
        fault.reach(subject.record())?;
        fault.hold()?;
    }
    Ok(())
}

pub fn blocked<S: Subject>(root: &StateRoot, name: &str, subject: S) -> Result<bool> {
    let Some(fault) = Fault::selected(root, name, &subject)? else {
        return Ok(false);
    };
    fault.reach_once(subject.record())?;
    Ok(true)
}

pub fn admit(root: &StateRoot, attempt: AttemptId) -> Result<()> {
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

pub fn service_capacity(root: &StateRoot, request: RequestId) -> Result<()> {
    inject(
        root,
        "service_capacity_busy",
        request.record(),
        Category::Busy,
        "injected service capacity pressure",
    )
}

// Whether this worker only pretends to run its sandboxes, so that a suite can
// have many more than the machine holds. All else about the worker is real.
pub fn simulated(root: &StateRoot) -> bool {
    matches!(Fault::armed(root, "simulate_sandboxes"), Ok(Some(_)))
}

// What a suite wants the NVIDIA driver to have said; `hang` stands for a driver
// that does not answer.
pub fn gpus(root: &StateRoot) -> Option<String> {
    loop {
        let answer = fs::read_to_string(Fault::armed(root, "gpus").ok()??.flag).ok()?;
        if answer.trim() != "hang" {
            return Some(answer);
        }

        thread::sleep(HOLD_INTERVAL);
    }
}

pub fn restart_delay(root: &StateRoot, normal: Duration) -> Duration {
    if matches!(Fault::armed(root, "restart_fast_backoff"), Ok(Some(_))) {
        FAST_RESTART_DELAY
    } else {
        normal
    }
}

// How long something lasts, from the milliseconds that a suite wrote to the file
// `name` so that it needn't wait for the normal time.
pub fn lifetime(root: &StateRoot, name: &str, normal: Duration) -> Duration {
    if !ENABLED {
        return normal;
    }

    fs::read_to_string(root.fault(name))
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .map_or(normal, Duration::from_millis)
}

// The time this controller stamps its records with, off by the milliseconds in
// `clock_offset_ms`, so that one machine can stand in for several.
pub fn wall_clock(root: &StateRoot) -> UnixMillis {
    let now = UnixMillis::now();
    if !ENABLED {
        return now;
    }

    let offset = fs::read_to_string(root.fault("clock_offset_ms"))
        .ok()
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or_default();
    UnixMillis::from_ms(now.as_ms().saturating_add_signed(offset))
}

pub async fn reply(root: &StateRoot, name: &str, subject: &(impl Display + ?Sized)) -> Result<()> {
    if !ENABLED || !hold_reply(root, name, subject.to_string()).await? {
        return Ok(());
    }

    Err(Error::internal(
        "injected lost response after owner side effect",
    ))
}

pub async fn delay_reply(
    root: &StateRoot,
    name: &str,
    subject: &(impl Display + ?Sized),
) -> Result<()> {
    if !ENABLED {
        return Ok(());
    }

    hold_reply(root, name, subject.to_string()).await.map(drop)
}

async fn hold_reply(root: &StateRoot, name: &str, binding: String) -> Result<bool> {
    let (root, name) = (root.to_owned(), name.to_owned());
    task::spawn_blocking(move || {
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

pub async fn reject_egress_launch(root: &StateRoot, attempt: AttemptId) -> Result<()> {
    if !ENABLED {
        return Ok(());
    }

    let root = root.to_owned();
    task::spawn_blocking(move || {
        let Some(fault) = Fault::armed(&root, "egress_launch_rejected")? else {
            return Ok(());
        };
        let selection =
            capsid_protocol::read_bounded(File::open(&fault.flag)?, MAX_SELECTION_BYTES)?;
        let code = str::from_utf8(&selection)
            .ok()
            .and_then(|selection| selection.strip_suffix('\n'))
            .and_then(|name| name.parse::<Category>().ok())
            .ok_or_else(|| Error::invalid("invalid rejection fault selection"))?;
        fault.reach(attempt.record())?;
        Err(Error::failure(
            code,
            "REJECTION_CANARY: raw controller diagnostic must not be persisted",
        ))
    })
    .await?
}
