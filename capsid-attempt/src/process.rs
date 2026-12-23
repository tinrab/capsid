use std::{
    process::{Child, Command},
    time::Duration,
};

use capsid_error::{Error, Result};
use capsid_host::output::Diagnostic;
use capsid_model::ProcessIdentity;
use serde::{Deserialize, Serialize};

const POLL_INTERVAL: Duration = Duration::from_millis(20);

// A child process as its parent records it, so that a parent that dies at any
// point leaves a record its successor can fence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProcessState {
    NotStarted,

    Starting,

    Running { process: ProcessIdentity },

    Exited { code: Option<i32> },
}

impl ProcessState {
    // Whether the recorded process still runs; a process that is starting has
    // no identity to check yet.
    pub fn is_live(&self) -> Result<bool> {
        match self {
            Self::Running { process } => Ok(capsid_host::process_is_live(process)?),
            Self::NotStarted | Self::Starting | Self::Exited { .. } => Ok(false),
        }
    }

    // Whether the record proves that no process runs: none was started, or
    // the one that was has been reaped.
    pub fn settled(&self) -> bool {
        matches!(self, Self::NotStarted | Self::Exited { .. })
    }
}

// Records `Starting` before the spawn and the child's identity after it, so a
// crash at any point leaves a record that still fences what the child uses.
pub fn spawn_recorded(
    command: &mut Command,
    mut save: impl FnMut(ProcessState) -> Result<()>,
) -> Result<Child> {
    save(ProcessState::Starting)?;
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            save(ProcessState::NotStarted)?;
            return Err(error.into());
        }
    };
    let result = capsid_host::process_identity(child.id())
        .map_err(Error::from)
        .and_then(|process| save(ProcessState::Running { process }));
    if let Err(error) = result {
        // A dead short-lived child can disappear before /proc inspection.
        // Waiting, rather than an inspection failure, proves termination.
        if child.try_wait()?.is_some() {
            save(ProcessState::Exited { code: None })?;
            return Ok(child);
        }

        capsid_host::reap(&mut child)?;
        save(ProcessState::Exited { code: None })?;
        return Err(error);
    }
    Ok(child)
}

// Runs a recorded child to its exit within `timeout`, records the exit, and
// fails with the end of its standard error if it did.
// `watch` runs while the child does, first once it is recorded; an error from
// it, like the timeout, kills the child.
pub fn run_recorded(
    command: &mut Command,
    what: &str,
    timeout: Duration,
    mut save: impl FnMut(ProcessState) -> Result<()>,
    mut watch: impl FnMut(&mut Child) -> Result<()>,
) -> Result<()> {
    let diagnostic = Diagnostic::of(command)?;
    let mut child = spawn_recorded(command, &mut save)?;
    let waited = capsid_core::poll_until(timeout, POLL_INTERVAL, || {
        if child.try_wait()?.is_some() {
            return Ok(Some(()));
        }

        watch(&mut child)?;
        Ok(None)
    })
    .and_then(|exited| exited.ok_or_else(|| Error::timed_out(format!("{what} timed out"))));
    let status = capsid_host::reap(&mut child)?;
    save(ProcessState::Exited {
        code: status.code(),
    })?;
    waited?;
    if !status.success() {
        return Err(Error::internal(format!(
            "{what} failed: {status}: {}",
            diagnostic.tail()?
        )));
    }
    Ok(())
}
