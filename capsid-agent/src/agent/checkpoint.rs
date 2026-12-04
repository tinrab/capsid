use capsid_guest::{Error, Result};
use capsid_protocol::{
    AttemptId, VERSION,
    checkpoint::{Action, Phase, Status},
};

use super::{Agent, MainProcess};
use crate::barrier::Barrier;

impl Agent {
    pub(crate) fn checkpoint_action(
        &mut self,
        envelope: AttemptId,
        version: u32,
        action: Action,
    ) -> Result<Status> {
        if version != VERSION {
            return Err(Error::Invalid("unsupported checkpoint capability"));
        }

        if let Action::Bind {
            checkpoint,
            attempt,
            realtime_ns,
            fork,
        } = action
        {
            if envelope != attempt {
                return Err(Error::Conflict(
                    "restore envelope does not match new attempt",
                ));
            }

            let barrier = self
                .checkpoint
                .as_mut()
                .ok_or(Error::NotFound("guest has no checkpoint barrier"))?;
            barrier.bind(checkpoint, attempt)?;
            set_realtime(realtime_ns)?;
            // A clone of a template boot must not keep the capturing attempt's identity.
            if fork || (barrier.before_launch() && self.fresh_template) {
                self.root.initialize_clone(attempt)?;
            }

            let status = barrier.status().clone();
            self.attempt = attempt;
            return Ok(status);
        }

        if envelope != self.attempt {
            return Err(Error::Conflict(
                "checkpoint request belongs to another attempt",
            ));
        }

        let cancelling = matches!(&action, Action::Cancel { .. });
        match action {
            Action::Prepare { checkpoint } => {
                if self.checkpoint.is_none() {
                    if self
                        .checkpoint_receipt
                        .as_ref()
                        .is_some_and(|status| status.checkpoint == checkpoint)
                    {
                        return Err(Error::Conflict("checkpoint identity was already released"));
                    }

                    let before_launch =
                        matches!(self.main, MainProcess::Ready) && self.boot.launch().is_none();
                    if self.boot.is_management()
                        || self.stop_deadline.is_some()
                        || (self.main.running().is_none() && !before_launch)
                    {
                        return Err(Error::Conflict(
                            "checkpoint requires a running application or a guest before launch",
                        ));
                    }

                    self.checkpoint = Some(Barrier::new(checkpoint, self.attempt, before_launch));
                }

                let barrier = self
                    .checkpoint
                    .as_mut()
                    .ok_or(Error::NotFound("missing checkpoint barrier"))?;
                if barrier.status().checkpoint != checkpoint
                    || barrier.status().phase == Phase::Bound
                {
                    return Err(Error::Conflict(
                        "another checkpoint owns this guest barrier",
                    ));
                }

                if barrier.status().phase == Phase::Preparing {
                    let main = match &self.main {
                        MainProcess::Started { process, .. } => {
                            Some(process.pid.as_raw().unsigned_abs())
                        }
                        MainProcess::Ready if barrier.before_launch() => None,
                        _ => return Err(Error::NotFound("checkpoint has no application process")),
                    };
                    barrier.quiesce(main)?;
                }
                Ok(barrier.status().clone())
            }
            Action::Resume { checkpoint } | Action::Cancel { checkpoint } => {
                let Some(barrier) = &self.checkpoint else {
                    return self
                        .checkpoint_receipt
                        .as_ref()
                        .filter(|status| {
                            status.checkpoint == checkpoint && status.attempt == envelope
                        })
                        .cloned()
                        .ok_or(Error::NotFound("guest has no matching checkpoint barrier"));
                };
                if barrier.status().checkpoint != checkpoint {
                    return Err(Error::Conflict("another checkpoint owns this barrier"));
                }

                let cancel = cancelling;
                if (cancel && barrier.status().phase == Phase::Bound)
                    || (!cancel && barrier.status().phase != Phase::Bound)
                {
                    return Err(Error::Conflict(
                        "checkpoint must be rebound before restore resume; cancel belongs to the source attempt",
                    ));
                }

                barrier.release()?;
                let mut status = barrier.status().clone();
                status.phase = Phase::Running;
                self.checkpoint = None;
                self.checkpoint_receipt = Some(status.clone());
                Ok(status)
            }
            Action::Bind { .. } => Err(Error::Internal("checkpoint binding dispatch failed")),
        }
    }
}

fn set_realtime(realtime_ns: u64) -> Result<()> {
    const NANOS: u64 = 1_000_000_000;
    let time = rustix::time::Timespec {
        tv_sec: i64::try_from(realtime_ns / NANOS)
            .map_err(|_| Error::Invalid("restore clock is out of range"))?,
        tv_nsec: i64::try_from(realtime_ns % NANOS)
            .map_err(|_| Error::Invalid("restore clock is out of range"))?,
    };
    rustix::time::clock_settime(rustix::time::ClockId::Realtime, time)?;
    Ok(())
}
