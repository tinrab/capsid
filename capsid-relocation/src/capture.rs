use std::fs;

use capsid_attempt::{
    ProcessState, Snapshot, SupervisorConfig,
    keys::{self, KeyRequest, Keys, Lookup, Sealed},
};
use capsid_checkpoint::{CaptureDone, CaptureFailure, CaptureIntent, opened, verify_manifest};
use capsid_controller::Context;
use capsid_core::{ErrorReport, IgnoreNotFound};
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, StateRoot};
use capsid_model::{
    ObservedState,
    checkpoint::{Checkpoint, Manifest, State},
    versions,
};
use capsid_protocol::reason;
use capsid_transfer::MANIFEST;
use capsid_worker_journal::WorkerJournal;

// The worker that ran the source captures and deletes its checkpoint files
// (`poll_worker`) and reports through its observations.
pub fn poll(context: &mut Context<'_>) -> Result<()> {
    for record in context.store.list_settling_checkpoints()? {
        let mut next = record.clone();
        match &record.state {
            // A capture that left its sandbox running has no stop to wait for.
            State::Captured if record.keep_running => next.state = State::Ready,
            State::Captured => {
                let instance = context.store.find_instance(record.instance)?;
                // A restore starts only an instance observed stopped, which
                // can trail the worker's termination proof by a command.
                let stopped = matches!(
                    instance.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                );
                if instance.attempt == record.source_attempt
                    && context.store.restart_ready(&instance)?
                    && stopped
                {
                    next.state = State::Ready;
                }
            }
            State::Restoring { attempt, .. } => {
                let instance = context.store.find_instance(record.instance)?;
                if instance.attempt != *attempt {
                    return Err(Error::invalid(
                        "checkpoint restore attempt changed outside its lifecycle owner",
                    ));
                }
                match &instance.observed {
                    _ if instance.observed_ready() => {
                        next.state = State::Ready;
                        next.last_error = None;
                    }
                    ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
                        next.last_error = Some(reason.clone());
                        next.state = State::Ready;
                    }
                    ObservedState::Stopped { .. } => {
                        next.last_error =
                            Some("restore attempt stopped before application readiness".into());
                        next.state = State::Ready;
                    }
                    _ => {}
                }
            }
            State::Creating
            | State::Deleting
            | State::Ready
            | State::Failed { .. }
            | State::Deleted => {}
        }
        if next != record {
            context.store.observe_checkpoint(&next)?;
        }
    }
    Ok(())
}

pub fn poll_worker(root: &StateRoot, keys: &dyn Keys, journal: &mut WorkerJournal) -> Result<()> {
    for record in journal.list_checkpoint_work()? {
        let mut next = record.clone();
        match &record.state {
            State::Creating => capture_or_explain(root, keys, &mut next),
            State::Deleting => delete(root, &mut next)?,
            _ => {}
        }
        if next != record {
            journal.observe_checkpoint_work(&next)?;
        }
    }
    Ok(())
}

fn capture_or_explain(root: &StateRoot, keys: &dyn Keys, record: &mut Checkpoint) {
    if let Err(error) = capture(root, keys, record) {
        // Missing or unreadable observations cannot release ownership.
        // Preserve the accepted operation and expose why it is pending.
        record.last_error = Some(reason::truncate(&format!(
            "checkpoint capture ownership could not be reconciled: {}",
            error.report()
        )));
    }
}

// Whether a supervisor still writes the checkpoint, which takes no notice of a
// deletion.
fn being_written(root: &StateRoot, record: &Checkpoint) -> Result<bool> {
    let attempt = root.attempt(record.source_attempt);
    let intent = capsid_host::read_json_optional::<CaptureIntent>(&attempt.checkpoint_intent())?;
    if intent.is_none_or(|intent| intent.id != record.id) {
        return Ok(false);
    }

    let snapshot = capsid_host::read_json_optional::<Snapshot>(&attempt.status())?;
    Ok(match snapshot {
        Some(snapshot) => {
            snapshot.host_boot_id == capsid_host::boot_id()?
                && capsid_host::process_is_live(&snapshot.supervisor)?
        }
        None => false,
    })
}

fn delete(root: &StateRoot, record: &mut Checkpoint) -> Result<()> {
    if being_written(root, record)? {
        return Ok(());
    }

    opened::remove(root, record.id)?;
    fs::remove_dir_all(root.checkpoint(record.id)).ignore_not_found()?;
    if root.checkpoints().try_exists()? {
        capsid_host::sync_directory(root.checkpoints())?;
    }

    record.manifest = None;
    record.state = State::Deleted;
    Ok(())
}

fn capture(root: &StateRoot, keys: &dyn Keys, record: &mut Checkpoint) -> Result<()> {
    let attempt = root.attempt(record.source_attempt);
    let failure = capsid_host::read_json_optional::<CaptureFailure>(&attempt.checkpoint_failure())?
        .filter(|failure| failure.checkpoint == record.id);
    if let Some(failure) = failure {
        if failure.schema_version != versions::STATE_RECORD {
            return Err(Error::invalid("unsupported checkpoint failure receipt"));
        }

        record.last_error = Some(failure.error.clone());
        record.state = State::Failed {
            error: failure.error,
            source_running: failure.source_resumed,
            busy: failure.busy,
        };
        return Ok(());
    }

    let done = capsid_host::read_json_optional::<CaptureDone>(&attempt.checkpoint_captured())?
        .filter(|done| done.checkpoint == record.id);
    if let Some(done) = done {
        if done.schema_version != versions::STATE_RECORD {
            return Err(Error::invalid("unsupported checkpoint capture receipt"));
        }

        match verified_manifest(root, record, &attempt) {
            Ok(manifest) => {
                record.manifest = Some(manifest);
                record.state = State::Captured;
                record.last_error = None;
            }
            Err(error) => {
                let error = reason::truncate(&format!(
                    "the capture left no verified complete checkpoint: {}",
                    error.report()
                ));
                record.last_error = Some(error.clone());
                record.state = State::Failed {
                    error,
                    source_running: true,
                    busy: false,
                };
            }
        }
        return Ok(());
    }

    let snapshot: Snapshot = capsid_host::read_json(&attempt.status())?;
    if snapshot.attempt != record.source_attempt {
        return Err(Error::invalid(
            "checkpoint source observation changed attempt identity",
        ));
    }

    let old_boot = snapshot.host_boot_id != capsid_host::boot_id()?;
    let terminated = old_boot
        || match &snapshot.runtime {
            ProcessState::Exited { .. } | ProcessState::NotStarted => true,
            ProcessState::Running { process } => !capsid_host::process_is_live(process)?,
            ProcessState::Starting => false,
        };
    if terminated {
        match verified_manifest(root, record, &attempt) {
            Ok(manifest) => {
                record.manifest = Some(manifest);
                record.state = State::Captured;
                record.last_error = None;
            }
            Err(error) => {
                let error = reason::truncate(&format!(
                    "source terminated without a verified complete checkpoint: {}",
                    error.report()
                ));
                record.last_error = Some(error.clone());
                record.state = State::Failed {
                    error,
                    source_running: false,
                    busy: false,
                };
            }
        }
    } else if !capsid_host::process_is_live(&snapshot.supervisor)? {
        record.last_error = Some("source supervisor is unavailable; waiting for owned VMM termination before checkpoint recovery".into());
        let config: SupervisorConfig = capsid_host::read_json(&attempt.supervisor())?;
        if config.instance != record.instance || config.attempt != record.source_attempt {
            return Err(Error::invalid(
                "checkpoint recovery changed the source VMM owner",
            ));
        }
        if let ProcessState::Running { process } = &snapshot.runtime {
            capsid_host::terminate_process(process)?;
        }
    } else if !attempt.checkpoint_intent().try_exists()? {
        // The supervisor seals the capture with the checkpoint's key, so the
        // intent waits for it.
        let request = KeyRequest {
            instance: record.instance,
            attempt: record.source_attempt,
            sealed: Sealed::Checkpoint(record.id),
        };
        match keys.lookup(request) {
            Lookup::Ready(key) => {
                keys::hand_over(root, record.source_attempt, request.sealed, &key)?;
            }
            Lookup::Waiting => return Ok(()),
            Lookup::Refused(reason) => {
                record.last_error = Some(reason::truncate(&format!(
                    "waiting for the checkpoint's key: {reason}"
                )));
                return Ok(());
            }
        }

        capsid_host::atomic_json(
            &attempt.checkpoint_intent(),
            &CaptureIntent {
                schema_version: versions::STATE_RECORD,
                id: record.id,
                instance: record.instance,
                source_attempt: record.source_attempt,
                purpose: record.purpose,
                keep_running: record.keep_running,
            },
        )?;
    }
    Ok(())
}

fn verified_manifest(
    root: &StateRoot,
    record: &Checkpoint,
    attempt: &AttemptDir,
) -> Result<Manifest> {
    let manifest: Manifest = capsid_host::read_json(&root.checkpoint(record.id).join(MANIFEST))?;
    if manifest.id != record.id
        || manifest.instance != record.instance
        || manifest.source_attempt != record.source_attempt
    {
        return Err(Error::invalid(
            "checkpoint manifest changed its accepted owner",
        ));
    }

    let config: SupervisorConfig = capsid_host::read_json(&attempt.supervisor())?;
    if manifest.spec != config.spec {
        return Err(Error::invalid(
            "checkpoint manifest changed instance configuration",
        ));
    }

    verify_manifest(
        &manifest,
        &root.checkpoint(manifest.id),
        root,
        &config.runtime.firecracker()?.firecracker,
    )?;
    Ok(manifest)
}
