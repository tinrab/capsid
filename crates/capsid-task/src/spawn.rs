use std::{
    iter,
    path::Path,
    process::{self, Child, Stdio},
};

use capsid_host::systemd::{UnitLimits, Units};
use capsid_model::{AttemptId, WorkloadId};

use crate::{Invocation, Task};

// Where a helper task runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement<'a> {
    // A transient systemd unit with the attempt's limits.
    Unit {
        units: &'a Units,
        attempt: AttemptId,
        limits: UnitLimits,
    },

    // A transient unit of its own beside the attempt's, without its limits. The
    // caller waits until the helper ends.
    Beside {
        units: &'a Units,
        attempt: AttemptId,
    },

    // A transient unit of the system's manager for the ports of a workload.
    Publisher {
        workload: WorkloadId,
    },

    // A child of this process, which the caller reaps.
    Child,
}

// Starts `executable` with the invocation and no standard streams. A unit is
// started through systemd-run, which answers once the unit runs or, beside an
// attempt, has ended, so only a child comes back.
pub fn spawn_helper(
    executable: &Path,
    invocation: &Invocation,
    placement: Placement,
) -> capsid_host::Result<Option<Child>> {
    let state_dir = &invocation.state_dir;
    let mut command = match placement {
        Placement::Unit {
            units: units @ Units::User { .. },
            attempt,
            limits,
        } => {
            // The helper runs in this process's namespaces, which the user's
            // manager doesn't share when this process runs in its own.
            let mut command = units.run_command(attempt, limits, state_dir, executable);
            let join = Task::Join {
                owner: capsid_host::process_identity(process::id())?,
                program: iter::once(executable.as_os_str().to_owned())
                    .chain(invocation.args())
                    .collect(),
            };
            command.args(Invocation::new(state_dir, join).args());
            command
        }
        Placement::Unit {
            units,
            attempt,
            limits,
        } => {
            let mut command = units.run_command(attempt, limits, state_dir, executable);
            command.args(invocation.args());
            command
        }
        Placement::Beside { units, attempt } => {
            let mut command = units.run_beside(attempt, executable);
            command.args(invocation.args());
            command
        }
        Placement::Publisher { workload } => {
            let mut command = Units::System.run_publisher(workload, state_dir, executable);
            command.args(invocation.args());
            command
        }
        Placement::Child => invocation.command(executable),
    };
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if placement == Placement::Child {
        return Ok(Some(command.spawn()?));
    }

    if !command.status()?.success() {
        return Err(capsid_host::Error::internal(format!(
            "systemd could not run the {} helper",
            invocation.task.name()
        )));
    }
    Ok(None)
}
