use std::{fs, path::Path};

use capsid_host::{AttemptDir, IgnoreNotFound, StateLayout};
use capsid_model::{
    ObservedState,
    checkpoint::{Checkpoint, Manifest, State},
    versions,
};
use capsid_protocol::{ErrorReport, reason};
use capsid_store::WorkerJournal;

use crate::{
    controller::Context,
    error::{Error, Result},
    supervisor::{
        ProcessState, Snapshot, SupervisorConfig,
        checkpoint::{CaptureFailure, CaptureIntent, directory, verify_manifest},
    },
};

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    let Context {
        root,
        store,
        worker,
        ..
    } = context;
    let root = *root;
    for mut record in store.list_checkpoints()? {
        let old_state = record.state.clone();
        let old_error = record.last_error.clone();
        // The worker that ran the source captures and deletes its checkpoint
        // files and reports through its observations.
        let remote = !matches!(record.state, State::Deleted)
            && store.find_instance(record.instance)?.worker.is_some();
        match &record.state {
            State::Creating | State::Deleting if remote => {}
            State::Creating => capture_or_explain(root, &mut record),
            State::Captured => {
                let instance = store.find_instance(record.instance)?;
                let terminated = if remote {
                    store.remote_restart_ready(&instance)?
                } else {
                    worker.instance_terminated(&instance)?
                };
                // A restore starts only an instance observed stopped, which
                // can trail the worker's termination proof by a command.
                let stopped = matches!(
                    instance.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                );
                if instance.attempt == record.source_attempt && terminated && stopped {
                    record.state = State::Ready;
                }
            }
            State::Restoring { attempt, .. } => {
                let instance = store.find_instance(record.instance)?;
                if instance.attempt != *attempt {
                    return Err(Error::invalid(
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
            State::Deleting => delete(root, &mut record)?,
            State::Ready | State::Failed { .. } | State::Deleted => {}
        }
        if record.state != old_state || record.last_error != old_error {
            store.observe_checkpoint(&record)?;
        }
    }
    Ok(())
}

// A worker's share of `poll` for the checkpoints of instances it runs.
pub(crate) fn poll_worker(root: &Path, journal: &mut WorkerJournal) -> Result<()> {
    for mut record in journal.list_checkpoint_work()? {
        let old_state = record.state.clone();
        let old_error = record.last_error.clone();
        match &record.state {
            State::Creating => capture_or_explain(root, &mut record),
            State::Deleting => delete(root, &mut record)?,
            _ => {}
        }
        if record.state != old_state || record.last_error != old_error {
            journal.observe_checkpoint_work(&record)?;
        }
    }
    Ok(())
}

fn capture_or_explain(root: &Path, record: &mut Checkpoint) {
    if let Err(error) = capture(root, record) {
        // Missing or unreadable observations cannot release ownership.
        // Preserve the accepted operation and expose why it is pending.
        record.last_error = Some(format!(
            "checkpoint capture ownership could not be reconciled: {}",
            error.report()
        ));
    }
}

fn delete(root: &Path, record: &mut Checkpoint) -> Result<()> {
    fs::remove_dir_all(directory(root, record.id)).ignore_not_found()?;
    if root.join("checkpoints").try_exists()? {
        capsid_host::sync_directory(root.join("checkpoints"))?;
    }

    record.manifest = None;
    record.state = State::Deleted;
    Ok(())
}

fn capture(root: &Path, record: &mut Checkpoint) -> Result<()> {
    let attempt = root.attempt(record.source_attempt);
    let failure = capsid_host::read_json_optional::<CaptureFailure>(&attempt.checkpoint_failure())?
        .filter(|failure| failure.checkpoint == record.id);
    if let Some(failure) = failure {
        if failure.version != versions::STATE_RECORD {
            return Err(Error::invalid("unsupported checkpoint failure receipt"));
        }

        record.last_error = Some(failure.error.clone());
        record.state = State::Failed {
            error: failure.error,
            source_running: failure.source_resumed,
        };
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
            ProcessState::Exited { .. } => true,
            ProcessState::Running { process } => !capsid_host::process_is_live(process)?,
            ProcessState::NotStarted => true,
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
        capsid_host::atomic_json(
            &attempt.checkpoint_intent(),
            &CaptureIntent {
                version: versions::STATE_RECORD,
                id: record.id,
                instance: record.instance,
                source_attempt: record.source_attempt,
            },
        )?;
    }
    Ok(())
}

fn verified_manifest(root: &Path, record: &Checkpoint, attempt: &AttemptDir) -> Result<Manifest> {
    let manifest: Manifest =
        capsid_host::read_json(&directory(root, record.id).join("manifest.json"))?;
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

    verify_manifest(&manifest, root, &config.runtime.firecracker()?.firecracker)?;
    Ok(manifest)
}
