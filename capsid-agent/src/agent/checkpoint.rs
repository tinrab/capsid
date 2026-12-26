use std::{fs, io::Write as _, time::Duration};

use capsid_core::{millis, procfs};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    AttemptId, CheckpointId, VERSION,
    boot::Platform,
    checkpoint::{Action, Notice, Phase, Status},
    guest::LifecycleEventKind,
};
use rustix::{
    fs::sync,
    time::{self, ClockId, Timespec},
};

use crate::{
    agent::{Agent, MainProcess},
    barrier::Barrier,
    platform,
    renewal::renew,
};

const URANDOM: &str = "/dev/urandom";

const DROP_CACHES: &str = "/proc/sys/vm/drop_caches";

const COMPACT_MEMORY: &str = "/proc/sys/vm/compact_memory";

const PAGES_AND_INODES: &str = "3";

impl Agent {
    pub(crate) fn checkpoint_action(
        &mut self,
        envelope: AttemptId,
        version: u32,
        action: Action,
    ) -> Result<Status> {
        if version != VERSION {
            return Err(Error::invalid("unsupported checkpoint capability"));
        }

        match action {
            Action::Bind {
                checkpoint,
                attempt,
                realtime_ns,
                fork,
                entropy,
            } => {
                if envelope != attempt {
                    return Err(Error::conflict(
                        "restore envelope does not match new attempt",
                    ));
                }

                self.bind_checkpoint(checkpoint, attempt, realtime_ns, fork, &entropy)
            }
            Action::Prepare {
                checkpoint,
                notice,
                flush,
                drop_cache: drops_cache,
            } => {
                self.check_envelope(envelope)?;
                let mut status = self.prepare_checkpoint(checkpoint, notice)?;
                if flush || drops_cache {
                    sync();
                }

                if drops_cache {
                    drop_cache()?;
                    status.free_mib = Some(procfs::meminfo()?.free_mib);
                }
                Ok(status)
            }
            Action::Resume { checkpoint } => {
                self.check_envelope(envelope)?;
                self.release_checkpoint(checkpoint, false)
            }
            Action::Cancel {
                checkpoint,
                captured,
            } => {
                self.check_envelope(envelope)?;
                // A release the host asks for again finds the barrier gone.
                let announced = self.checkpoint.as_ref().is_some_and(Barrier::announced);
                let status = self.release_checkpoint(checkpoint, true)?;
                if captured && announced {
                    self.wakefulness.record(LifecycleEventKind::Resumed);
                }
                Ok(status)
            }
        }
    }

    fn check_envelope(&self, envelope: AttemptId) -> Result<()> {
        if envelope != self.attempt {
            return Err(Error::conflict(
                "checkpoint request belongs to another attempt",
            ));
        }
        Ok(())
    }

    fn bind_checkpoint(
        &mut self,
        checkpoint: CheckpointId,
        attempt: AttemptId,
        realtime_ns: u64,
        fork: bool,
        entropy: &[u8],
    ) -> Result<Status> {
        let barrier = self
            .checkpoint
            .as_mut()
            .ok_or_else(|| Error::not_found("guest has no checkpoint barrier"))?;
        barrier.bind(checkpoint, attempt)?;
        // gVisor takes the time and its randomness from the host.
        let mut missed_ms = None;
        if platform::current() == Platform::Vm {
            // The guest's clock stopped at the capture.
            let captured =
                Duration::try_from(time::clock_gettime(ClockId::Realtime)).unwrap_or_default();
            set_realtime(realtime_ns)?;
            missed_ms = Some(millis(
                Duration::from_nanos(realtime_ns).saturating_sub(captured),
            ));
            fs::OpenOptions::new()
                .write(true)
                .open(URANDOM)?
                .write_all(entropy)?;
            renew();
        }

        // A fork, or a sandbox restored from a boot snapshot that others
        // share, must not keep the capturing attempt's identity.
        if fork || barrier.before_launch() {
            self.root.write_machine_id(attempt)?;
        }

        let (status, announced) = (barrier.status().clone(), barrier.announced());
        if attempt != self.attempt
            && let Some(credentials) = &self.credentials
        {
            credentials.refresh();
        }

        // A bind the host asks for again finds the attempt already bound.
        if attempt != self.attempt {
            self.wakefulness.record(match (fork, announced) {
                (true, _) => LifecycleEventKind::Forked,
                (false, true) => LifecycleEventKind::Woke {
                    slept_ms: missed_ms,
                },
                (false, false) => LifecycleEventKind::Restored { lost_ms: missed_ms },
            });
        }

        self.attempt = attempt;
        Ok(status)
    }

    fn prepare_checkpoint(
        &mut self,
        checkpoint: CheckpointId,
        notice: Option<Notice>,
    ) -> Result<Status> {
        if self.checkpoint.is_none() {
            self.begin_checkpoint(checkpoint, notice)?;
        }

        let barrier = self
            .checkpoint
            .as_mut()
            .ok_or_else(|| Error::internal("the checkpoint barrier was not kept"))?;
        if barrier.status().checkpoint != checkpoint || barrier.status().phase == Phase::Bound {
            return Err(Error::conflict(
                "another checkpoint owns this guest barrier",
            ));
        }

        if barrier.status().phase == Phase::Preparing {
            let main = match &self.main {
                MainProcess::Started { process, .. } => {
                    Some(process.pid.as_raw_pid().unsigned_abs())
                }
                MainProcess::Ready if barrier.before_launch() => None,
                _ => {
                    return Err(Error::conflict(
                        "the application ended before its checkpoint",
                    ));
                }
            };
            barrier.quiesce(main)?;
        }
        Ok(barrier.status().clone())
    }

    fn begin_checkpoint(&mut self, checkpoint: CheckpointId, notice: Option<Notice>) -> Result<()> {
        if self
            .checkpoint_receipt
            .as_ref()
            .is_some_and(|status| status.checkpoint == checkpoint)
        {
            return Err(Error::conflict("checkpoint identity was already released"));
        }

        let before_launch = matches!(self.main, MainProcess::Ready) && self.boot.launch().is_none();
        if self.boot.is_management()
            || self.stop_deadline.is_some()
            || (self.main.running().is_none() && !before_launch)
        {
            return Err(Error::conflict(
                "checkpoint requires a running application or a guest before launch",
            ));
        }

        self.checkpoint = Some(Barrier::new(
            checkpoint,
            self.attempt,
            before_launch,
            notice.is_some(),
        ));
        if let Some(notice) = notice.filter(|_| !before_launch) {
            self.wakefulness.notify_sleeping(notice);
        }
        Ok(())
    }

    // Resume follows a restore that rebound the barrier; cancel releases the
    // source attempt's own barrier.
    fn release_checkpoint(&mut self, checkpoint: CheckpointId, cancel: bool) -> Result<Status> {
        let Some(barrier) = &self.checkpoint else {
            return self
                .checkpoint_receipt
                .as_ref()
                .filter(|status| status.checkpoint == checkpoint && status.attempt == self.attempt)
                .cloned()
                .ok_or_else(|| Error::not_found("guest has no matching checkpoint barrier"));
        };
        if barrier.status().checkpoint != checkpoint {
            return Err(Error::conflict("another checkpoint owns this barrier"));
        }

        if cancel == (barrier.status().phase == Phase::Bound) {
            return Err(Error::conflict(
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
}

// Only what is on the disk already goes.
fn drop_cache() -> Result<()> {
    Ok(fs::write(DROP_CACHES, PAGES_AND_INODES)?)
}

// Gives the page cache's memory back to the host. The balloon reports only
// whole blocks of 2 MiB, and the cache is scattered over many.
pub(crate) fn return_cache() -> Result<()> {
    drop_cache()?;
    Ok(fs::write(COMPACT_MEMORY, "1")?)
}

fn set_realtime(realtime_ns: u64) -> Result<()> {
    let time = Timespec::try_from(Duration::from_nanos(realtime_ns))
        .map_err(|error| Error::invalid("restore clock is out of range").with_source(error))?;
    time::clock_settime(ClockId::Realtime, time)?;
    Ok(())
}
