//! Boot-relative boundaries for measuring the actual cold-start path.

use std::{io, path::Path};

use serde::{Deserialize, Serialize};

use crate::{domain::AttemptId, host, restart::BootTime};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Timeline {
    version: u32,
    attempt: AttemptId,
    preparation_started: BootTime,
    files_ready: Option<BootTime>,
    vmm_started: Option<BootTime>,
    management_ready: Option<BootTime>,
}

pub(super) enum Boundary {
    Preparation,
    FilesReady,
    VmmStarted,
    ManagementReady,
}

pub(super) fn record(directory: &Path, attempt: AttemptId, boundary: Boundary) -> io::Result<()> {
    let now = host::boot_time()?;
    let path = directory.join("startup.json");
    let mut timeline = if matches!(boundary, Boundary::Preparation) {
        Timeline {
            version: 1,
            attempt,
            preparation_started: now.clone(),
            files_ready: None,
            vmm_started: None,
            management_ready: None,
        }
    } else {
        host::read_json::<Timeline>(&path)?
    };
    if timeline.version != 1
        || timeline.attempt != attempt
        || !timeline.preparation_started.reached_by(&now)
    {
        return Err(io::Error::other(
            "startup timing ownership or host boot changed",
        ));
    }
    match boundary {
        Boundary::Preparation => {}
        Boundary::FilesReady => timeline.files_ready = Some(now),
        Boundary::VmmStarted => timeline.vmm_started = Some(now),
        Boundary::ManagementReady => {
            if timeline.management_ready.is_some() {
                return Ok(());
            }
            timeline.management_ready = Some(now);
        }
    }
    host::atomic_json(&path, &timeline)
}
