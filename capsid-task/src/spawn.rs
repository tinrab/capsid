use std::{
    path::Path,
    process::{Child, Command, Stdio},
};

use capsid_host::systemd::{self, UnitLimits};
use capsid_model::{AttemptId, WorkloadId};

use crate::Invocation;

// Where a helper task runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    // A transient systemd unit with the attempt's limits.
    Unit {
        attempt: AttemptId,
        limits: UnitLimits,
    },

    // A transient systemd unit for the ports of a workload.
    Publisher {
        workload: WorkloadId,
    },

    // A child of this process, which the caller reaps.
    Child,
}

// Starts `executable` with the invocation and no standard streams. A unit is
// started through systemd-run, which answers once the unit runs, so only a
// child comes back.
pub fn spawn_helper(
    executable: &Path,
    invocation: &Invocation,
    placement: Placement,
) -> capsid_host::Result<Option<Child>> {
    let mut command = match placement {
        Placement::Unit { attempt, limits } => systemd::run_command(attempt, limits, executable),
        Placement::Publisher { workload } => systemd::run_publisher(workload, executable),
        Placement::Child => Command::new(executable),
    };
    command
        .args(invocation.args())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if placement == Placement::Child {
        return Ok(Some(command.spawn()?));
    }

    if !command.status()?.success() {
        return Err(capsid_host::Error::internal(format!(
            "systemd could not start the {} helper",
            invocation.task.kind()
        )));
    }
    Ok(None)
}
