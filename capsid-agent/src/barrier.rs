use std::{
    process,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use capsid_core::{IgnoreNotFound, procfs};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    AttemptId, CheckpointId, VERSION,
    checkpoint::{Phase, Status},
};

use crate::pause::Pause;

pub(crate) struct Barrier {
    status: Status,

    pause: Pause,

    // A barrier taken before launch captures a booted guest that clones share.
    before_launch: bool,

    // Whether the guest's programs were told of the capture.
    announced: bool,

    // When its programs stopped.
    quiesced_at: SystemTime,
}

impl Barrier {
    pub(crate) fn new(
        checkpoint: CheckpointId,
        attempt: AttemptId,
        before_launch: bool,
        announced: bool,
    ) -> Self {
        Self {
            before_launch,
            announced,
            status: Status {
                version: VERSION,
                checkpoint,
                source_attempt: attempt,
                attempt,
                phase: Phase::Preparing,
                free_mib: None,
            },
            pause: Pause::default(),
            quiesced_at: UNIX_EPOCH,
        }
    }

    pub(crate) fn status(&self) -> &Status {
        &self.status
    }

    pub(crate) fn before_launch(&self) -> bool {
        self.before_launch
    }

    pub(crate) fn announced(&self) -> bool {
        self.announced
    }

    // How long the programs have stood still at `now`, by the host's clock.
    pub(crate) fn missed(&self, now: Duration) -> Duration {
        now.saturating_sub(self.quiesced_at.duration_since(UNIX_EPOCH).unwrap_or(now))
    }

    pub(crate) fn bind(&mut self, checkpoint: CheckpointId, attempt: AttemptId) -> Result<()> {
        if self.status.checkpoint != checkpoint
            || !matches!(self.status.phase, Phase::Quiesced | Phase::Bound)
            || attempt == self.status.source_attempt
            || (self.status.phase == Phase::Bound && attempt != self.status.attempt)
        {
            return Err(Error::conflict(
                "restored checkpoint or attempt does not match its barrier",
            ));
        }

        self.status.attempt = attempt;
        self.status.phase = Phase::Bound;
        Ok(())
    }

    pub(crate) fn quiesce(&mut self, main: Option<u32>) -> Result<()> {
        if process::id() != 1 {
            return Err(Error::conflict("checkpoint barrier requires guest PID 1"));
        }

        self.pause.stop_all()?;
        if let Some(main) = main
            && procfs::stat(main)
                .ignore_not_found()?
                .is_none_or(|task| task.exited())
        {
            return Err(Error::conflict(
                "application exited before checkpoint quiescence",
            ));
        }

        self.quiesced_at = SystemTime::now();
        self.status.phase = Phase::Quiesced;
        Ok(())
    }

    pub(crate) fn release(&self) -> Result<()> {
        self.pause.release()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_restore_binding_fences_source_and_cannot_change_again() -> Result<()> {
        let (checkpoint, source, new) = (CheckpointId::new(), AttemptId::new(), AttemptId::new());
        let mut barrier = Barrier::new(checkpoint, source, false, true);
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
