use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::mpsc::{self, RecvTimeoutError, SyncSender},
    thread,
    time::{Duration, Instant},
};

use cell_protocol::{GuestAction, GuestResult, GuestState};

use super::{ProcessState, Snapshot, StopIntent, SupervisorConfig, publish_observation, startup};
use crate::{
    checkpoint::{self, CaptureIntent},
    domain::{ObservedState, StartupStage},
    error::{Error, Result},
    fault, host,
    logs::{LogStream, RetainedLog},
    netns::NetworkLease,
    pool::{Deadline, controller::DEADLINE_FILE},
    publication::TcpPorts,
    runtime::{Channel, Process, RuntimeConfig, label},
    secrets::LaunchEnvironment,
    versions,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_GRACE: Duration = Duration::from_secs(2);
const TERMINAL_GRACE: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(50);
const LOG_CATCH_UP: Duration = Duration::from_millis(200);
const LOG_FLUSH_INTERVAL: Duration = Duration::from_millis(200);
const MAX_MANAGEMENT_LIFETIME_MS: u64 = 300_000;

pub(crate) fn supervise_files(
    child: &mut Process,
    config: &SupervisorConfig,
    directory: &Path,
    snapshot: &mut Snapshot,
    expires_ms: u64,
) -> Result<()> {
    snapshot.runtime = ProcessState::Running {
        process: host::process_identity(child.id())?,
    };
    let status = directory.join("status.json");
    host::atomic_json(&status, snapshot)?;
    let startup_deadline = Instant::now() + STARTUP_TIMEOUT;
    let expiry = Instant::now()
        + Duration::from_millis(
            expires_ms
                .saturating_sub(host::unix_millis()?)
                .min(MAX_MANAGEMENT_LIFETIME_MS),
        );
    let channel = Channel::of(state_root(directory)?, config);
    let mut ready = false;
    let mut stopping = None;
    loop {
        if let Some(exit) = child.try_wait()? {
            if !matches!(snapshot.observed, ObservedState::Stopped { .. }) {
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("file-management guest exited: {exit}"),
                };
            }
            return Ok(());
        }

        if stopping.is_none()
            && (directory.join("stop.json").try_exists()? || Instant::now() >= expiry)
        {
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
            snapshot.observed = ObservedState::Stopped { outcome: None };
            return Ok(());
        }

        if stopping.is_none() && !ready {
            if let Ok(GuestResult::State {
                state: GuestState::Ready,
            }) = channel.request(config.attempt, label::MANAGEMENT_HELLO, GuestAction::Hello)
            {
                configure_volumes(&channel, config)?;
                match channel.request(
                    config.attempt,
                    label::MANAGEMENT_ENABLE,
                    GuestAction::ManageFiles {
                        user: config.spec.process.user.clone(),
                    },
                )? {
                    GuestResult::State {
                        state: GuestState::FilesReady,
                    } => {
                        ready = true;
                        snapshot.observed = ObservedState::Running {
                            application_ready: false,
                            readiness: None,
                        };
                        host::atomic_json(&status, snapshot)?;
                    }
                    result => {
                        return Err(Error::internal(format!(
                            "could not enable file management: {result:?}"
                        )));
                    }
                }
            }
            if !ready && Instant::now() >= startup_deadline {
                return Err(Error::timed_out(
                    "file-management guest readiness deadline expired",
                ));
            }
        }

        if stopping.is_some() {
            snapshot.observed = ObservedState::Stopped { outcome: None };
        }

        thread::sleep(POLL_INTERVAL);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep boot-owned resources and the nonpersistent launch environment explicit."
)]
pub(crate) fn supervise(
    child: &mut Process,
    config: &SupervisorConfig,
    root: &Path,
    directory: &Path,
    snapshot: &mut Snapshot,
    publications: &mut TcpPorts,
    mut network: Option<&mut NetworkLease>,
    mut launch_environment: Option<LaunchEnvironment>,
) -> Result<()> {
    let identity = match host::process_identity(child.id()) {
        Ok(identity) => identity,
        Err(error) => {
            if let Some(status) = child.try_wait()? {
                snapshot.observed = ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: format!("VMM exited before guest startup: {status}"),
                };
                return Ok(());
            }
            return Err(error.into());
        }
    };
    snapshot.runtime = ProcessState::Running { process: identity };
    startup::record(directory, config.attempt, startup::Boundary::VmmStarted)?;
    let status_path = directory.join("status.json");
    publish_observation(&status_path, snapshot, publications)?;
    let mut persisted_snapshot = snapshot.clone();
    let mut persisted_log_end = None;
    let deadline = Instant::now() + STARTUP_TIMEOUT;
    let mut stop_deadline = None;
    let mut stop_sent = false;
    let mut application_attempted = config.restore.is_some();
    let mut launched = false;
    let mut workspace_capable = config.startup_workspaces.is_empty();
    let mut workspace_blocked = None;
    let mut terminal_deadline = None;
    let mut logs = RetainedLog::default();
    let channel = Channel::of(state_root(directory)?, config);
    let mut pool_deadline: Option<Deadline> = None;
    loop {
        if pool_deadline.is_none() {
            let path = directory.join(DEADLINE_FILE);
            if path.try_exists()? {
                let accepted: Deadline = host::read_json(&path)?;
                if accepted.version != versions::STATE_RECORD
                    || accepted.selection.attempt != config.attempt
                    || accepted.selection.instance != config.instance
                {
                    return Err(Error::internal("invalid pool lease deadline owner"));
                }

                pool_deadline = Some(accepted);
            }
        }

        let mut lease_limit = None;
        if let Some(accepted) = &pool_deadline {
            let now = host::boot_time()?;
            let remaining = if accepted.selection.deadline.boot_id == now.boot_id {
                accepted
                    .selection
                    .deadline
                    .millis
                    .saturating_sub(now.millis)
            } else {
                0
            };
            lease_limit = Some(Instant::now() + Duration::from_millis(remaining));
            if accepted.selection.deadline.boot_id != now.boot_id
                || accepted.selection.deadline.reached_by(&now)
            {
                publications.disable();
                stop_deadline.get_or_insert_with(Instant::now);
            }
        }

        let checkpoint_intent = directory.join("checkpoint.json");
        if launched && stop_deadline.is_none() && checkpoint_intent.try_exists()? {
            let intent: CaptureIntent = host::read_json(&checkpoint_intent)?;
            publications.close();
            snapshot.observed = ObservedState::Running {
                application_ready: false,
                readiness: None,
            };
            host::atomic_json(&status_path, snapshot)?;
            fault::point(
                state_root(directory)?,
                "session_before_capture",
                config.attempt,
            )?;
            match checkpoint::capture(state_root(directory)?, config, root, &intent) {
                Ok(_) => {
                    fault::point(
                        state_root(directory)?,
                        "session_after_publish",
                        config.attempt,
                    )?;
                    child.kill()?;
                    child.wait()?;
                    fault::point(
                        state_root(directory)?,
                        "session_after_vmm_exit",
                        config.attempt,
                    )?;
                    snapshot.observed = ObservedState::Stopped { outcome: None };
                    return Ok(());
                }
                Err(error) => {
                    let published = checkpoint::directory(state_root(directory)?, intent.id)
                        .join("manifest.json")
                        .try_exists()?;
                    let resumed =
                        !published && checkpoint::cancel_capture(config, root, &intent).is_ok();
                    host::atomic_json(
                        &directory.join("checkpoint-error.json"),
                        &serde_json::json!({"version":versions::STATE_RECORD,"checkpoint":intent.id,"source_resumed":resumed,"error":error.to_string()}),
                    )?;
                    fs::rename(
                        &checkpoint_intent,
                        directory.join("checkpoint-handled.json"),
                    )?;
                    if !resumed {
                        return Err(error);
                    }

                    if root.join("checkpoint-stage").try_exists()? {
                        fs::remove_dir_all(root.join("checkpoint-stage"))?;
                    }

                    let ports = if config.publisher.is_none() {
                        config.spec.published_ports.as_slice()
                    } else {
                        &[]
                    };
                    *publications = TcpPorts::bind(ports)?;
                    publications.start(channel.clone(), config.attempt)?;
                }
            }
        }

        if let Some(network) = &mut network {
            network.check()?;
        }

        publications.check()?;
        if !matches!(
            snapshot.observed,
            ObservedState::Pending { .. } | ObservedState::Running { .. }
        ) {
            publications.disable();
        }

        if let Some(status) = child.try_wait()? {
            if !matches!(
                snapshot.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                snapshot.observed = if application_attempted {
                    ObservedState::Unknown {
                        reason: format!(
                            "VMM exited with {status} without a confirmed application result"
                        ),
                    }
                } else {
                    ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Boot,
                        reason: format!("VMM exited during guest startup: {status}"),
                    }
                };
            }
            return Ok(());
        }

        if stop_deadline.is_none() && directory.join("stop.json").exists() {
            publications.disable();
            let intent: StopIntent = host::read_json(&directory.join("stop.json"))?;
            let remaining = intent
                .grace_ms
                .min(30_000)
                .saturating_sub(host::unix_millis()?.saturating_sub(intent.requested_ms));
            stop_deadline = Some(Instant::now() + Duration::from_millis(remaining));
        }

        if let Some(stop_deadline) = stop_deadline
            && Instant::now() >= stop_deadline
        {
            child.kill()?;
            child.wait()?;
            if !matches!(
                snapshot.observed,
                ObservedState::Stopped { outcome: Some(_) }
            ) {
                snapshot.observed = ObservedState::Stopped { outcome: None };
            }
            return Ok(());
        }

        let lifecycle_limit = [
            lease_limit,
            stop_deadline,
            terminal_deadline,
            (!launched).then_some(deadline),
        ]
        .into_iter()
        .flatten()
        .min();
        let request = |id, action| {
            let timeout = lifecycle_limit
                .map(|limit| limit.saturating_duration_since(Instant::now()))
                .unwrap_or(REQUEST_TIMEOUT)
                .min(REQUEST_TIMEOUT);
            channel.request_timeout(config.attempt, id, action, timeout)
        };
        if stop_deadline.is_some() && !stop_sent {
            stop_sent = request(label::STOP, GuestAction::Stop { grace_ms: 1000 }).is_ok();
        }

        let response = request(label::STATUS, GuestAction::Status);
        if let Ok(GuestResult::State { state }) = response {
            match state {
                GuestState::Ready if !application_attempted => {
                    startup::record(
                        directory,
                        config.attempt,
                        startup::Boundary::ManagementReady,
                    )?;
                    if let Err(error) = configure_volumes(&channel, config) {
                        child.kill()?;
                        child.wait()?;
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Application,
                            reason: error.to_string(),
                        };
                        return Ok(());
                    }

                    snapshot.observed = ObservedState::Pending {
                        stage: if config.startup_workspaces.is_empty() {
                            StartupStage::Application
                        } else {
                            StartupStage::Workspaces
                        },
                        reason: None,
                    };
                    publish_observation(&status_path, snapshot, publications)?;
                    persisted_snapshot.clone_from(snapshot);
                    application_attempted = true;
                }
                GuestState::Ready if launched => {
                    snapshot.observed = ObservedState::Unknown {
                        reason: "guest lost its application state during the same boot".to_owned(),
                    };
                    return Ok(());
                }
                GuestState::Ready => {}
                GuestState::FilesReady => {
                    return Err(Error::internal(
                        "application boot unexpectedly entered management mode",
                    ));
                }
                GuestState::Running {
                    application_ready,
                    readiness,
                    ..
                } => {
                    launched = true;
                    snapshot.observed = ObservedState::Running {
                        application_ready,
                        readiness,
                    };
                }
                GuestState::Exited { outcome } => {
                    snapshot.observed = ObservedState::Stopped {
                        outcome: Some(outcome),
                    };
                    terminal_deadline.get_or_insert(Instant::now() + TERMINAL_GRACE);
                }
                GuestState::LaunchFailed { message } => {
                    child.kill()?;
                    child.wait()?;
                    snapshot.observed = ObservedState::Failed {
                        code: None,
                        stage: StartupStage::Application,
                        reason: message,
                    };
                    return Ok(());
                }
            }

            if application_attempted
                && !launched
                && matches!(snapshot.observed, ObservedState::Pending { .. })
                && stop_deadline.is_none()
            {
                if !workspace_capable {
                    workspace_capable = matches!(
                        request(label::WORKSPACE_CAPABILITIES, GuestAction::Capabilities),
                        Ok(GuestResult::Capabilities {
                            workspace_mounts: true
                        })
                    );
                    if !workspace_capable {
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Workspaces,
                            reason: "guest does not support required workspace startup mounts"
                                .into(),
                        };
                        child.kill()?;
                        child.wait()?;
                        return Ok(());
                    }
                }

                let result = request(
                    label::MAIN_LAUNCH,
                    GuestAction::Launch {
                        workspaces: config.startup_workspaces.clone(),
                        argv: config.spec.argv.clone(),
                        env: launch_environment
                            .as_ref()
                            .map_or(&config.spec.environment, |environment| environment.expose())
                            .clone(),
                        settings: config.spec.process.clone(),
                    },
                );
                match result {
                    Ok(GuestResult::WorkspacesPending { version, message })
                        if version == cell_protocol::VERSION =>
                    {
                        workspace_blocked = Some(message);
                        snapshot.observed = ObservedState::Pending {
                            stage: StartupStage::Workspaces,
                            reason: None,
                        };
                    }
                    Ok(GuestResult::State {
                        state:
                            GuestState::Running {
                                application_ready,
                                readiness,
                                ..
                            },
                    }) => {
                        launched = true;
                        snapshot.observed = ObservedState::Running {
                            application_ready,
                            readiness,
                        };
                    }
                    Ok(GuestResult::State {
                        state: GuestState::LaunchFailed { message },
                    }) => {
                        child.kill()?;
                        child.wait()?;
                        snapshot.observed = ObservedState::Failed {
                            code: None,
                            stage: StartupStage::Application,
                            reason: message,
                        };
                        return Ok(());
                    }
                    _ => {}
                }
            }

            if launched {
                launch_environment.take();
            }

            let log_deadline = Instant::now() + LOG_CATCH_UP;
            let mut logs_caught_up = false;
            for _ in 0..32 {
                if Instant::now() >= log_deadline
                    || (stop_deadline.is_none() && directory.join("stop.json").exists())
                {
                    break;
                }

                let limit = lifecycle_limit.map_or(log_deadline, |limit| limit.min(log_deadline));
                match channel.request_timeout(
                    config.attempt,
                    label::LOGS,
                    GuestAction::Logs { offset: logs.end },
                    limit.saturating_duration_since(Instant::now()),
                ) {
                    Ok(GuestResult::Logs {
                        offset,
                        next_offset,
                        bytes,
                        ..
                    }) if offset.checked_add(bytes.len() as u64) == Some(next_offset) => {
                        if bytes.is_empty() {
                            logs_caught_up = true;
                            break;
                        }

                        logs.append(offset, &bytes)?;
                    }
                    _ => break,
                }
            }

            // Quiet polls need no disk allocation. Only advance these cursors
            // after durable publication; changed output and exit facts still
            // have to reach storage before acknowledging the guest.
            if persisted_log_end != Some(logs.end) {
                host::atomic_json(&directory.join(LogStream::Application.file_name()), &logs)?;
                persisted_log_end = Some(logs.end);
            }

            if *snapshot != persisted_snapshot {
                publish_observation(&status_path, snapshot, publications)?;
                persisted_snapshot.clone_from(snapshot);
            }
            // The exit result and final available output are durable before ACK.
            if terminal_deadline.is_some() && logs_caught_up {
                let _ = request(label::EXIT_ACK, GuestAction::AckExit);
            }
        }

        if !launched && Instant::now() >= deadline && terminal_deadline.is_none() {
            child.kill()?;
            child.wait()?;
            snapshot.observed = if let Some(reason) = workspace_blocked {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Workspaces,
                    reason: format!("required workspace startup deadline expired: {reason}"),
                }
            } else if application_attempted {
                ObservedState::Unknown {
                    reason: "application launch response was not confirmed before startup deadline"
                        .to_owned(),
                }
            } else {
                ObservedState::Failed {
                    code: None,
                    stage: StartupStage::Boot,
                    reason: "guest readiness deadline expired".to_owned(),
                }
            };
            return Ok(());
        }

        if terminal_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Ok(());
        }

        thread::sleep(POLL_INTERVAL);
    }
}

pub(crate) fn state_root(attempt: &Path) -> Result<&Path> {
    attempt
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| Error::internal("attempt directory has no state root"))
}

pub(crate) fn capture(
    stdout: impl Read + Send + 'static,
    stderr: impl Read + Send + 'static,
    path: PathBuf,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let (sender, receiver) = mpsc::sync_channel(8);
        let stdout = pipe(stdout, sender.clone());
        let stderr = pipe(stderr, sender);
        let mut log = RetainedLog::default();
        let mut last_flush = Instant::now();
        let mut dirty = false;
        loop {
            match receiver.recv_timeout(LOG_FLUSH_INTERVAL) {
                Ok(bytes) => {
                    log.append(log.end, &bytes)?;
                    dirty = true;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if dirty && last_flush.elapsed() >= LOG_FLUSH_INTERVAL {
                host::atomic_json(&path, &log)?;
                last_flush = Instant::now();
                dirty = false;
            }
        }

        stdout
            .join()
            .map_err(|_| Error::internal("serial stdout reader panicked"))??;
        stderr
            .join()
            .map_err(|_| Error::internal("serial stderr reader panicked"))??;
        host::atomic_json(&path, &log)
    })
}

pub(crate) fn pipe(
    mut reader: impl Read + Send + 'static,
    sender: SyncSender<Vec<u8>>,
) -> thread::JoinHandle<io::Result<()>> {
    thread::spawn(move || {
        let mut bytes = [0; 4096];
        loop {
            match reader.read(&mut bytes) {
                Ok(0) => return Ok(()),
                Ok(count) => {
                    if sender.send(bytes[..count].to_vec()).is_err() {
                        return Ok(());
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
    })
}

fn configure_volumes(channel: &Channel, config: &SupervisorConfig) -> Result<()> {
    // Docker mounts a container's volumes itself.
    if config.spec.mounts.is_empty() || matches!(config.runtime, RuntimeConfig::Docker(_)) {
        return Ok(());
    }

    let mounts = config
        .spec
        .mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| {
            Ok(cell_protocol::volume::Mount {
                device: u8::try_from(index)?,
                target: mount.target.clone(),
                read_only: mount.read_only,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    match channel.request(
        config.attempt,
        label::VOLUME_MOUNTS,
        GuestAction::MountVolumes { mounts },
    )? {
        GuestResult::State {
            state: GuestState::Ready,
        } => Ok(()),
        GuestResult::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::internal(
            "unexpected guest volume mount acknowledgement",
        )),
    }
}
