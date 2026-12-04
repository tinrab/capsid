use std::{
    fs, io, thread,
    time::{Duration, Instant},
};

use capsid_guest::{Error, Result};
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

pub(crate) struct Barrier {
    status: Status,
    stopped: Vec<(i32, u64)>,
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

    pub(crate) fn quiesce(&mut self, main: Option<i32>) -> Result<()> {
        if std::process::id() != 1 {
            return Err(Error::Conflict("checkpoint barrier requires guest PID 1"));
        }

        let deadline = Instant::now() + QUIESCE_TIMEOUT;
        loop {
            let mut moving = false;
            for entry in fs::read_dir("/proc")? {
                let entry = entry?;
                let Some(pid) = entry
                    .file_name()
                    .to_str()
                    .and_then(|value| value.parse::<i32>().ok())
                    .filter(|pid| *pid > 1)
                else {
                    continue;
                };
                let Some(task) = inspect(pid)? else {
                    continue;
                };
                if task.kernel || matches!(task.state, 'T' | 't' | 'Z' | 'X') {
                    continue;
                }

                moving = true;
                if self.stopped.len() >= 4096 {
                    return Err(Error::Conflict("too many guest processes to checkpoint"));
                }
                match kill(Pid::from_raw(pid), Signal::SIGSTOP) {
                    Ok(()) => {
                        if !self.stopped.contains(&(pid, task.ticks)) {
                            self.stopped.push((pid, task.ticks));
                        }
                    }
                    Err(nix::errno::Errno::ESRCH) => {}
                    Err(failure) => return Err(failure.into()),
                }
            }

            if !moving {
                if let Some(main) = main
                    && !inspect(main)?.is_some_and(|task| !matches!(task.state, 'Z' | 'X'))
                {
                    return Err(Error::Conflict(
                        "application exited before checkpoint quiescence",
                    ));
                }

                self.status.phase = Phase::Quiesced;
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(Error::TimedOut("guest process quiescence"));
            }

            thread::sleep(QUIESCE_POLL);
        }
    }

    pub(crate) fn release(&self) -> Result<()> {
        for &(pid, ticks) in &self.stopped {
            if inspect(pid)?
                .is_some_and(|task| task.ticks == ticks && !matches!(task.state, 'Z' | 'X'))
            {
                match kill(Pid::from_raw(pid), Signal::SIGCONT) {
                    Ok(()) | Err(nix::errno::Errno::ESRCH) => {}
                    Err(failure) => return Err(failure.into()),
                }
            }
        }
        Ok(())
    }
}

struct Task {
    state: char,
    ticks: u64,
    kernel: bool,
}

fn inspect(pid: i32) -> Result<Option<Task>> {
    let text = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(text) => text,
        Err(failure) if failure.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(failure) => return Err(failure.into()),
    };
    let fields: Vec<_> = text
        .rsplit_once(')')
        .ok_or(Error::Corrupt("invalid guest process stat"))?
        .1
        .split_whitespace()
        .collect();
    let state = fields
        .first()
        .and_then(|field| field.chars().next())
        .ok_or(Error::Corrupt("missing guest process state"))?;
    let flags: u64 = fields
        .get(6)
        .ok_or(Error::Corrupt("missing guest process flags"))?
        .parse()
        .map_err(|_| Error::Corrupt("invalid guest process stat"))?;
    let ticks = fields
        .get(19)
        .ok_or(Error::Corrupt("missing guest process identity"))?
        .parse()
        .map_err(|_| Error::Corrupt("invalid guest process stat"))?;
    Ok(Some(Task {
        state,
        ticks,
        kernel: flags & 0x0020_0000 != 0,
    }))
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
