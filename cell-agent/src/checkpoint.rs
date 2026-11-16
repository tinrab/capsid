use std::{
    fs, io, thread,
    time::{Duration, Instant},
};

use cell_guest::{Error, Result};
use cell_protocol::{
    VERSION,
    checkpoint::{Action, Phase, Status},
};
use nix::{
    sys::signal::{Signal, kill},
    unistd::Pid,
};

use crate::agent::{Agent, MainProcess};

const QUIESCE_TIMEOUT: Duration = Duration::from_secs(2);

const QUIESCE_POLL: Duration = Duration::from_millis(5);

pub(crate) struct Barrier {
    status: Status,
    stopped: Vec<(i32, u64)>,
}

impl Barrier {
    fn new(checkpoint: String, attempt: String) -> Self {
        Self {
            status: Status {
                version: VERSION,
                checkpoint,
                source_attempt: attempt.clone(),
                attempt,
                phase: Phase::Preparing,
            },
            stopped: Vec::new(),
        }
    }

    fn bind(&mut self, checkpoint: &str, attempt: &str) -> Result<()> {
        if self.status.checkpoint != checkpoint
            || !matches!(self.status.phase, Phase::Quiesced | Phase::Bound)
            || attempt == self.status.source_attempt
            || (self.status.phase == Phase::Bound && attempt != self.status.attempt)
        {
            return Err(Error::Rejected(
                "restored checkpoint or attempt does not match its barrier",
            ));
        }

        self.status.attempt = attempt.into();
        self.status.phase = Phase::Bound;
        Ok(())
    }

    fn quiesce(&mut self, main: i32) -> Result<()> {
        if std::process::id() != 1 {
            return Err(Error::Rejected("checkpoint barrier requires guest PID 1"));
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
                    return Err(Error::Rejected("too many guest processes to checkpoint"));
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
                if !inspect(main)?.is_some_and(|task| !matches!(task.state, 'Z' | 'X')) {
                    return Err(Error::Rejected(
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

    fn release(&self) -> Result<()> {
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

pub(crate) fn handle(
    agent: &mut Agent,
    envelope: &str,
    version: u32,
    action: Action,
) -> Result<Status> {
    if version != VERSION {
        return Err(Error::Rejected("unsupported checkpoint capability"));
    }

    let checkpoint = match &action {
        Action::Prepare { checkpoint }
        | Action::Bind { checkpoint, .. }
        | Action::Resume { checkpoint }
        | Action::Cancel { checkpoint } => checkpoint,
    };
    uuid::Uuid::parse_str(checkpoint)
        .map_err(|_| Error::Rejected("invalid checkpoint identity"))?;
    if let Action::Bind { attempt, .. } = &action {
        uuid::Uuid::parse_str(attempt)
            .map_err(|_| Error::Rejected("invalid restored attempt identity"))?;
        if envelope != attempt {
            return Err(Error::Rejected(
                "restore envelope does not match new attempt",
            ));
        }

        let barrier = agent
            .checkpoint
            .as_mut()
            .ok_or(Error::Rejected("guest has no checkpoint barrier"))?;
        barrier.bind(checkpoint, attempt)?;
        agent.attempt.clone_from(attempt);
        return Ok(barrier.status.clone());
    }

    if envelope != agent.attempt {
        return Err(Error::Rejected(
            "checkpoint request belongs to another attempt",
        ));
    }

    let cancelling = matches!(&action, Action::Cancel { .. });
    match action {
        Action::Prepare { checkpoint } => {
            if agent.checkpoint.is_none() {
                if agent
                    .checkpoint_receipt
                    .as_ref()
                    .is_some_and(|status| status.checkpoint == checkpoint)
                {
                    return Err(Error::Rejected("checkpoint identity was already released"));
                }

                if agent.boot.is_management()
                    || agent.stop_deadline.is_some()
                    || agent.main.running().is_none()
                {
                    return Err(Error::Rejected("checkpoint requires a running application"));
                }

                agent.checkpoint = Some(Barrier::new(checkpoint.clone(), agent.attempt.clone()));
            }

            let barrier = agent
                .checkpoint
                .as_mut()
                .ok_or(Error::Rejected("missing checkpoint barrier"))?;
            if barrier.status.checkpoint != checkpoint || barrier.status.phase == Phase::Bound {
                return Err(Error::Rejected(
                    "another checkpoint owns this guest barrier",
                ));
            }

            if barrier.status.phase == Phase::Preparing {
                let MainProcess::Started { process, .. } = &agent.main else {
                    return Err(Error::Rejected("checkpoint has no application process"));
                };
                barrier.quiesce(process.pid.as_raw())?;
            }
            Ok(barrier.status.clone())
        }
        Action::Resume { checkpoint } | Action::Cancel { checkpoint } => {
            let Some(barrier) = &agent.checkpoint else {
                return agent
                    .checkpoint_receipt
                    .as_ref()
                    .filter(|status| status.checkpoint == checkpoint && status.attempt == envelope)
                    .cloned()
                    .ok_or(Error::Rejected("guest has no matching checkpoint barrier"));
            };
            if barrier.status.checkpoint != checkpoint {
                return Err(Error::Rejected("another checkpoint owns this barrier"));
            }

            let cancel = cancelling;
            if (cancel && barrier.status.phase == Phase::Bound)
                || (!cancel && barrier.status.phase != Phase::Bound)
            {
                return Err(Error::Rejected(
                    "checkpoint must be rebound before restore resume; cancel belongs to the source attempt",
                ));
            }

            barrier.release()?;
            let mut status = barrier.status.clone();
            status.phase = Phase::Running;
            agent.checkpoint = None;
            agent.checkpoint_receipt = Some(status.clone());
            Ok(status)
        }
        Action::Bind { .. } => Err(Error::Rejected("checkpoint binding dispatch failed")),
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
        .ok_or(Error::Rejected("invalid guest process stat"))?
        .1
        .split_whitespace()
        .collect();
    let state = fields
        .first()
        .and_then(|field| field.chars().next())
        .ok_or(Error::Rejected("missing guest process state"))?;
    let flags: u64 = fields
        .get(6)
        .ok_or(Error::Rejected("missing guest process flags"))?
        .parse()
        .map_err(|_| Error::Rejected("invalid guest process stat"))?;
    let ticks = fields
        .get(19)
        .ok_or(Error::Rejected("missing guest process identity"))?
        .parse()
        .map_err(|_| Error::Rejected("invalid guest process stat"))?;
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
        let mut barrier = Barrier::new("checkpoint".into(), "source".into());
        assert!(barrier.bind("checkpoint", "new").is_err());
        barrier.status.phase = Phase::Quiesced;
        assert!(barrier.bind("other", "new").is_err());
        assert!(barrier.bind("checkpoint", "source").is_err());
        barrier.bind("checkpoint", "new")?;
        barrier.bind("checkpoint", "new")?;
        assert!(barrier.bind("checkpoint", "different").is_err());
        assert_eq!(barrier.status.phase, Phase::Bound);
        Ok(())
    }
}
