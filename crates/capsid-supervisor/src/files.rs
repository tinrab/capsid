use std::{
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use capsid_attempt::{ProcessState, SupervisorConfig};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{ObservedState, StartupStage, time::UnixMillis};
use capsid_protocol::{GuestAction, GuestResult, GuestState, reason};
use capsid_runtime::{Channel, Process, label};

use crate::{
    boot::Attempt,
    guest::configure_volumes,
    monitor::{POLL_INTERVAL, STARTUP_TIMEOUT, STOP_GRACE},
};

const MANAGEMENT_TTL: Duration = Duration::from_mins(5);

pub(crate) fn supervise(
    attempt: &mut Attempt<'_>,
    child: &mut Process,
    expires_at: UnixMillis,
) -> Result<()> {
    attempt.status.snapshot.runtime = ProcessState::Running {
        process: capsid_host::process_identity(child.id())?,
    };
    attempt.status.write()?;
    let startup_deadline = Instant::now() + STARTUP_TIMEOUT;
    let expiry = Instant::now()
        + expires_at
            .duration_since(UnixMillis::now())
            .min(MANAGEMENT_TTL);
    let config = Arc::clone(&attempt.config);
    let channel = Channel::of(attempt.state, &config.launch());
    let mut ready = false;
    let mut stopping = None;
    loop {
        if let Some(exit) = child.try_wait()? {
            if !matches!(
                attempt.status.snapshot.observed,
                ObservedState::Stopped { .. }
            ) {
                attempt.status.observe(ObservedState::Failed {
                    category: None,
                    stage: StartupStage::Boot,
                    reason: reason::truncate(&format!("file-management guest exited: {exit}")),
                });
            }
            return Ok(());
        }

        if stopping.is_none()
            && (attempt.directory.stop().try_exists()? || Instant::now() >= expiry)
        {
            // A guest that misses the stop request is killed after STOP_GRACE.
            let _ = channel.request(
                config.attempt,
                label::MANAGEMENT_STOP,
                GuestAction::Stop { grace_ms: 0 },
            );
            stopping = Some(Instant::now() + STOP_GRACE);
        }

        if stopping.is_some_and(|deadline| Instant::now() >= deadline) {
            child.kill()?;
            child.wait()?;
            attempt
                .status
                .observe(ObservedState::Stopped { outcome: None });
            return Ok(());
        }

        if stopping.is_none() && !ready {
            ready = enable_file_management(&channel, &config, attempt.state)?;
            if ready {
                attempt.status.observe(ObservedState::Running {
                    application_ready: false,
                    readiness: None,
                    sidecars: Vec::new(),
                    changes: 0,
                });
                attempt.status.write()?;
            } else if Instant::now() >= startup_deadline {
                return Err(Error::timed_out(
                    "file-management guest readiness deadline expired",
                ));
            }
        }

        if stopping.is_some() {
            attempt
                .status
                .observe(ObservedState::Stopped { outcome: None });
        }

        thread::sleep(POLL_INTERVAL);
    }
}

fn enable_file_management(
    channel: &Channel,
    config: &SupervisorConfig,
    state: &StateRoot,
) -> Result<bool> {
    let hello = channel.request(config.attempt, label::MANAGEMENT_HELLO, GuestAction::Hello);
    if !matches!(
        hello,
        Ok(GuestResult::State {
            state: GuestState::Ready,
        })
    ) {
        return Ok(false);
    }

    configure_volumes(channel, config, state)?;
    match channel.request(
        config.attempt,
        label::MANAGEMENT_ENABLE,
        GuestAction::ManageFiles {
            user: config.spec.process.user.clone(),
        },
    )? {
        GuestResult::State {
            state: GuestState::FilesReady,
        } => Ok(true),
        result => Err(Error::internal(format!(
            "could not enable file management: {result:?}"
        ))),
    }
}
