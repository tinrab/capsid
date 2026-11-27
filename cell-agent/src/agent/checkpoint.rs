use cell_guest::{Error, Result};
use cell_protocol::{
    VERSION,
    checkpoint::{Action, Phase, Status},
};

use super::{Agent, MainProcess};
use crate::checkpoint::Barrier;

impl Agent {
    fn checkpoint_action(
        &mut self,
        envelope: &str,
        version: u32,
        action: Action,
    ) -> Result<Status> {
        if version != VERSION {
            return Err(Error::Invalid("unsupported checkpoint capability"));
        }

        let checkpoint = match &action {
            Action::Prepare { checkpoint }
            | Action::Bind { checkpoint, .. }
            | Action::Resume { checkpoint }
            | Action::Cancel { checkpoint } => checkpoint,
        };
        uuid::Uuid::parse_str(checkpoint)
            .map_err(|_| Error::Invalid("invalid checkpoint identity"))?;
        if let Action::Bind { attempt, .. } = &action {
            uuid::Uuid::parse_str(attempt)
                .map_err(|_| Error::Corrupt("invalid restored attempt identity"))?;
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
            self.attempt.clone_from(attempt);
            return Ok(barrier.status().clone());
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

                    if self.boot.is_management()
                        || self.stop_deadline.is_some()
                        || self.main.running().is_none()
                    {
                        return Err(Error::Conflict("checkpoint requires a running application"));
                    }

                    self.checkpoint = Some(Barrier::new(checkpoint.clone(), self.attempt.clone()));
                }

                let barrier = self
                    .checkpoint
                    .as_mut()
                    .ok_or(Error::NotFound("missing checkpoint barrier"))?;
                if barrier.status().checkpoint != checkpoint || barrier.status().phase == Phase::Bound {
                    return Err(Error::Conflict(
                        "another checkpoint owns this guest barrier",
                    ));
                }

                if barrier.status().phase == Phase::Preparing {
                    let MainProcess::Started { process, .. } = &self.main else {
                        return Err(Error::NotFound("checkpoint has no application process"));
                    };
                    barrier.quiesce(process.pid.as_raw())?;
                }
                Ok(barrier.status().clone())
            }
            Action::Resume { checkpoint } | Action::Cancel { checkpoint } => {
                let Some(barrier) = &self.checkpoint else {
                    return self
                        .checkpoint_receipt
                        .as_ref()
                        .filter(|status| status.checkpoint == checkpoint && status.attempt == envelope)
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
