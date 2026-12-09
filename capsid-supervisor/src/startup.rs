use capsid_error::{Error, Result};
use capsid_host::AttemptDir;
use capsid_model::{AttemptId, time::BootTime, versions};
use serde::{Deserialize, Serialize};

use crate::snapshot::Use;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Timeline {
    schema_version: u32,
    attempt: AttemptId,
    preparation_started: BootTime,
    files_ready: Option<BootTime>,
    runtime_started: Option<BootTime>,
    management_ready: Option<BootTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot: Option<Use>,
}

pub(crate) enum Boundary {
    Preparation,
    FilesReady,
    RuntimeStarted,
    ManagementReady,
}

pub(crate) fn record(directory: &AttemptDir, attempt: AttemptId, boundary: Boundary) -> Result<()> {
    let boot = capsid_host::boot_time()?;
    let path = directory.startup();
    let mut timeline = if matches!(boundary, Boundary::Preparation) {
        Timeline {
            schema_version: versions::STATE_RECORD,
            attempt,
            preparation_started: boot.clone(),
            files_ready: None,
            runtime_started: None,
            management_ready: None,
            snapshot: None,
        }
    } else {
        capsid_host::read_json::<Timeline>(&path)?
    };
    if timeline.schema_version != versions::STATE_RECORD
        || timeline.attempt != attempt
        || !timeline.preparation_started.reached_by(&boot)
    {
        return Err(Error::internal(
            "startup timing ownership or host boot changed",
        ));
    }

    match boundary {
        Boundary::Preparation => {}
        Boundary::FilesReady => timeline.files_ready = Some(boot),
        Boundary::RuntimeStarted => timeline.runtime_started = Some(boot),
        Boundary::ManagementReady => {
            if timeline.management_ready.is_some() {
                return Ok(());
            }

            timeline.management_ready = Some(boot);
        }
    }
    Ok(capsid_host::atomic_json(&path, &timeline)?)
}

// Records whether the attempt restored a boot snapshot or captured one.
pub(crate) fn snapshot(directory: &AttemptDir, attempt: AttemptId, used: Use) -> Result<()> {
    let path = directory.startup();
    let mut timeline = capsid_host::read_json::<Timeline>(&path)?;
    if timeline.attempt != attempt {
        return Err(Error::internal("startup timing ownership changed"));
    }

    timeline.snapshot = Some(used);
    Ok(capsid_host::atomic_json(&path, &timeline)?)
}
