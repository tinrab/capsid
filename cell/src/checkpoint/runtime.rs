//! Reconcile accepted checkpoint intent without repeating guest execution or restore admission.

use super::{CaptureIntent, Manifest, Record, State, directory, invalid};
use crate::{
    domain::ObservedState,
    host,
    store::ControllerStore,
    supervisor::{ProcessState, Snapshot, SupervisorConfig},
    versions,
    worker::Worker,
};
use serde::Deserialize;
use std::{fs, io, path::Path};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CaptureFailure {
    version: u32,
    checkpoint: uuid::Uuid,
    source_resumed: bool,
    error: String,
}

pub(crate) fn poll(root: &Path, store: &mut ControllerStore, worker: &Worker) -> io::Result<()> {
    for mut record in store.checkpoints().map_err(io::Error::other)? {
        let old_state = record.state.clone();
        let old_error = record.last_error.clone();
        match &record.state {
            State::Creating => {
                if let Err(error) = capture(root, &mut record) {
                    // Missing or unreadable observations cannot release ownership.
                    // Preserve the accepted operation and expose why it is pending.
                    record.last_error = Some(format!(
                        "checkpoint capture ownership could not be reconciled: {error}"
                    ));
                }
            }
            State::Captured => {
                let instance = store
                    .get(&record.instance.to_string())
                    .map_err(io::Error::other)?;
                if instance.attempt == record.source_attempt
                    && worker.instance_terminated(&instance)?
                {
                    record.state = State::Ready;
                }
            }
            State::Restoring { attempt, .. } => {
                let instance = store
                    .get(&record.instance.to_string())
                    .map_err(io::Error::other)?;
                if instance.attempt != *attempt {
                    return Err(invalid(
                        "checkpoint restore attempt changed outside its lifecycle owner",
                    ));
                }
                match &instance.observed {
                    ObservedState::Running {
                        application_ready, ..
                    } if *application_ready || instance.spec.process.readiness.is_none() => {
                        record.state = State::Ready;
                        record.last_error = None;
                    }
                    ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
                        record.last_error = Some(reason.clone());
                        record.state = State::Ready;
                    }
                    ObservedState::Stopped { .. } => {
                        record.last_error =
                            Some("restore attempt stopped before application readiness".into());
                        record.state = State::Ready;
                    }
                    _ => {}
                }
            }
            State::Deleting => {
                let files = directory(root, record.id);
                match fs::remove_dir_all(&files) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
                if root.join("checkpoints").try_exists()? {
                    fs::File::open(root.join("checkpoints"))?.sync_all()?;
                }
                record.manifest = None;
                record.state = State::Deleted;
            }
            State::Ready | State::Failed { .. } | State::Deleted => {}
        }
        if record.state != old_state || record.last_error != old_error {
            store
                .observe_checkpoint(&record)
                .map_err(io::Error::other)?;
        }
    }
    Ok(())
}

fn capture(root: &Path, record: &mut Record) -> io::Result<()> {
    let attempt = root
        .join("attempts")
        .join(record.source_attempt.to_string());
    let failure = match host::read_json::<CaptureFailure>(&attempt.join("checkpoint-error.json")) {
        Ok(failure) if failure.checkpoint == record.id => Some(failure),
        Ok(_) => None,
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
    };
    if let Some(failure) = failure {
        if failure.version != versions::STATE {
            return Err(invalid("unsupported checkpoint failure receipt"));
        }
        record.last_error = Some(failure.error.clone());
        record.state = State::Failed {
            error: failure.error,
            source_running: failure.source_resumed,
        };
        return Ok(());
    }
    let snapshot: Snapshot = host::read_json(&attempt.join("status.json"))?;
    if snapshot.attempt != record.source_attempt {
        return Err(invalid(
            "checkpoint source observation changed attempt identity",
        ));
    }
    let manifest_file = directory(root, record.id).join("manifest.json");
    let old_boot = snapshot.host_boot_id != host::boot_id()?;
    let terminated = old_boot
        || match &snapshot.runtime {
            ProcessState::Exited { .. } => true,
            ProcessState::Running { process } => !host::process_is_live(process)?,
            ProcessState::NotStarted => true,
            ProcessState::Starting => false,
        };
    if terminated {
        let result = (|| {
            let manifest: Manifest = host::read_json(&manifest_file)?;
            if manifest.id != record.id
                || manifest.instance != record.instance
                || manifest.source_attempt != record.source_attempt
            {
                return Err(invalid("checkpoint manifest changed its accepted owner"));
            }
            let config: SupervisorConfig = host::read_json(&attempt.join("supervisor.json"))?;
            if manifest.spec != config.spec {
                return Err(invalid(
                    "checkpoint manifest changed instance configuration",
                ));
            }
            manifest.verify(root, &config.runtime.firecracker()?.firecracker)?;
            Ok(manifest)
        })();
        match result {
            Ok(manifest) => {
                record.manifest = Some(manifest);
                record.state = State::Captured;
                record.last_error = None;
            }
            Err(error) => {
                let error =
                    format!("source terminated without a verified complete checkpoint: {error}");
                record.last_error = Some(error.clone());
                record.state = State::Failed {
                    error,
                    source_running: false,
                };
            }
        }
    } else if !host::process_is_live(&snapshot.supervisor)? {
        record.last_error = Some("source supervisor is unavailable; waiting for owned VMM termination before checkpoint recovery".into());
        let config: SupervisorConfig = host::read_json(&attempt.join("supervisor.json"))?;
        if config.instance != record.instance || config.attempt != record.source_attempt {
            return Err(invalid("checkpoint recovery changed the source VMM owner"));
        }
        if let ProcessState::Running { process } = &snapshot.runtime {
            host::terminate_process(process)?;
        }
    } else if !attempt.join("checkpoint.json").try_exists()? {
        host::atomic_json(
            &attempt.join("checkpoint.json"),
            &CaptureIntent {
                version: versions::STATE,
                id: record.id,
                instance: record.instance,
                source_attempt: record.source_attempt,
            },
        )?;
    }
    Ok(())
}
