use std::{fs, time::Duration};

use capsid_guest::{Error, Result, poll_until, process};
use capsid_protocol::{
    AttemptId, CheckpointId, VERSION,
    checkpoint::{Phase, Status},
};
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};

const QUIESCE_TIMEOUT: Duration = Duration::from_secs(2);

const QUIESCE_POLL: Duration = Duration::from_millis(5);

const MAX_STOPPED: usize = 4096;

pub(crate) struct Barrier {
    status: Status,
    stopped: Vec<(u32, u64)>,
    // A barrier taken before launch captures a booted guest that clones share.
    before_launch: bool,
}

impl Barrier {
    pub(crate) fn new(checkpoint: CheckpointId, attempt: AttemptId, before_launch: bool) -> Self {
        Self {
            before_launch,
            status: Status {
                version: VERSION,
                checkpoint,
                source_attempt: attempt,
                attempt,
                phase: Phase::Preparing,
            },
            stopped: Vec::new(),
        }
    }

    pub(crate) fn status(&self) -> &Status {
        &self.status
    }

    pub(crate) fn before_launch(&self) -> bool {
        self.before_launch
    }

    pub(crate) fn bind(&mut self, checkpoint: CheckpointId, attempt: AttemptId) -> Result<()> {
        if self.status.checkpoint != checkpoint
            || !matches!(self.status.phase, Phase::Quiesced | Phase::Bound)
            || attempt == self.status.source_attempt
            || (self.status.phase == Phase::Bound && attempt != self.status.attempt)
        {
            return Err(Error::Conflict(
                "restored checkpoint or attempt does not match its barrier",
            ));
        }

        self.status.attempt = attempt;
        self.status.phase = Phase::Bound;
        Ok(())
    }

    pub(crate) fn quiesce(&mut self, main: Option<u32>) -> Result<()> {
        if std::process::id() != 1 {
            return Err(Error::Conflict("checkpoint barrier requires guest PID 1"));
        }

        poll_until(QUIESCE_TIMEOUT, QUIESCE_POLL, || self.stop_moving())?
            .ok_or(Error::TimedOut("guest process quiescence"))?;
        if let Some(main) = main
            && !process::stat(main)?.is_some_and(|task| !task.exited())
        {
            return Err(Error::Conflict(
                "application exited before checkpoint quiescence",
            ));
        }

        self.status.phase = Phase::Quiesced;
        Ok(())
    }

    // Stops every running guest process; Some once none was left running.
    fn stop_moving(&mut self) -> Result<Option<()>> {
        let mut moving = false;
        for entry in fs::read_dir("/proc")? {
            let entry = entry?;
            let Some(pid) = entry
                .file_name()
                .to_str()
                .and_then(|value| value.parse::<u32>().ok())
                .filter(|pid| *pid > 1)
            else {
                continue;
            };
            let Some(task) = process::stat(pid)? else {
                continue;
            };
            if task.kernel_thread() || task.stopped() || task.exited() {
                continue;
            }

            moving = true;
            if self.stopped.len() >= MAX_STOPPED {
                return Err(Error::Conflict("too many guest processes to checkpoint"));
            }
            match kill(Pid::from_raw(pid as i32), Signal::SIGSTOP) {
                Ok(()) => {
                    if !self.stopped.contains(&(pid, task.start_ticks)) {
                        self.stopped.push((pid, task.start_ticks));
                    }
                }
                Err(nix::errno::Errno::ESRCH) => {}
                Err(failure) => return Err(failure.into()),
            }
        }
        Ok((!moving).then_some(()))
    }

    pub(crate) fn release(&self) -> Result<()> {
        for &(pid, ticks) in &self.stopped {
            if process::stat(pid)?.is_some_and(|task| task.start_ticks == ticks && !task.exited()) {
                match kill(Pid::from_raw(pid as i32), Signal::SIGCONT) {
                    Ok(()) | Err(nix::errno::Errno::ESRCH) => {}
                    Err(failure) => return Err(failure.into()),
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_restore_binding_fences_source_and_cannot_change_again() -> Result<()> {
        let (checkpoint, source, new) = (CheckpointId::new(), AttemptId::new(), AttemptId::new());
        let mut barrier = Barrier::new(checkpoint, source, false);
        assert!(barrier.bind(checkpoint, new).is_err());
        barrier.status.phase = Phase::Quiesced;
        assert!(barrier.bind(CheckpointId::new(), new).is_err());
        assert!(barrier.bind(checkpoint, source).is_err());
        barrier.bind(checkpoint, new)?;
        barrier.bind(checkpoint, new)?;
        assert!(barrier.bind(checkpoint, AttemptId::new()).is_err());
        assert_eq!(barrier.status.phase, Phase::Bound);
        Ok(())
    }
}
