use std::{
    ffi::OsStr,
    io,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use capsid_core::diagnostic;
use capsid_error::Result;
use rustix::process::{Pid, Signal, kill_process};

const RESTART_DELAY: Duration = Duration::from_secs(5);

// Both close their sessions and tell the other hosts before they exit.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

// BIRD or keepalived, which stops when this process dies.
pub(crate) struct Daemon {
    name: &'static str,

    child: Option<Child>,

    ended: Option<(Instant, String)>,
}

impl Daemon {
    pub(crate) fn new(name: &'static str) -> Self {
        Self {
            name,
            child: None,
            ended: None,
        }
    }

    pub(crate) fn runs(&self) -> bool {
        self.child.is_some()
    }

    // Whether it runs, after it was started or ended by itself. One that ended
    // comes back after a wait.
    pub(crate) fn keep(&mut self, directory: &Path, args: &[impl AsRef<OsStr>]) -> Result<bool> {
        if let Some(child) = &mut self.child {
            let Some(status) = child.try_wait()? else {
                return Ok(true);
            };
            diagnostic::error!("{} ended: {status}", self.name);
            self.child = None;
            self.ended = Some((Instant::now(), status.to_string()));
        }

        if self
            .ended
            .as_ref()
            .is_some_and(|(ended, _)| ended.elapsed() < RESTART_DELAY)
        {
            return Ok(false);
        }

        // The helper's own standard output belongs to the daemon.
        let child = Command::new("setpriv")
            .args(["--pdeathsig", "TERM", "--", self.name])
            .args(args)
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()?;
        self.child = Some(child);
        Ok(true)
    }

    pub(crate) fn reload(&self) -> Result<()> {
        self.signal(Signal::HUP)
    }

    // Why it doesn't run.
    pub(crate) fn failure(&self) -> Option<String> {
        if self.child.is_some() {
            return None;
        }
        self.ended
            .as_ref()
            .map(|(_, status)| format!("{} ended: {status}", self.name))
    }

    pub(crate) fn stop(&mut self) -> Result<()> {
        self.signal(Signal::TERM)?;
        if let Some(mut child) = self.child.take() {
            capsid_host::wait_bounded(&mut child, STOP_TIMEOUT)?;
        }

        self.ended = None;
        Ok(())
    }

    fn signal(&self, signal: Signal) -> Result<()> {
        if let Some(child) = &self.child {
            kill_process(Pid::from_child(child), signal).map_err(io::Error::from)?;
        }
        Ok(())
    }
}
