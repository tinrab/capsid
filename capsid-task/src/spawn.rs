use std::{
    iter,
    path::Path,
    process::{self, Child, Stdio},
};

use capsid_host::systemd::{Manager, UnitLimits};
use capsid_model::{AttemptId, WorkloadId};

use crate::{Invocation, Task};

// Where a helper task runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement<'a> {
    // A transient systemd unit with the attempt's limits.
    Unit {
        manager: &'a Manager,
        attempt: AttemptId,
        limits: UnitLimits,
    },

    // A transient unit of the system's manager for the ports of a workload.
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
        Placement::Unit {
            manager: manager @ Manager::User { .. },
            attempt,
            limits,
        } => {
            // The helper runs in this process's namespaces, which the user's
            // manager doesn't share when this process runs in its own.
            let mut command = manager.run_command(attempt, limits, executable);
            let join = Task::Join {
                owner: capsid_host::process_identity(process::id())?,
                program: iter::once(executable.as_os_str().to_owned())
                    .chain(invocation.args())
                    .collect(),
            };
            command.args(Invocation::new(&invocation.state_dir, join).args());
            command
        }
        Placement::Unit {
            manager,
            attempt,
            limits,
        } => {
            let mut command = manager.run_command(attempt, limits, executable);
            command.args(invocation.args());
            command
        }
        Placement::Publisher { workload } => {
            let mut command = Manager::System.run_publisher(workload, executable);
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
            "systemd could not start the {} helper",
            invocation.task.kind()
        )));
    }
    Ok(None)
}
