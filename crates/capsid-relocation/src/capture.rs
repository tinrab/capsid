use std::path::Path;

use capsid_attempt::{
    ProcessState, Snapshot, SupervisorConfig,
    keys::{self, KeyRequest, Keys, Lookup, Sealed},
};
use capsid_checkpoint::{
    self as checkpoint, CaptureDone, CaptureFailure, CaptureIntent, opened, verify_manifest,
};
use capsid_controller::Context;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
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
        let settled = settle(context, &record);
        context.failures.isolate("checkpoint", record.id, settled)?;
    }
    Ok(())
}

fn settle(context: &mut Context<'_>, record: &Checkpoint) -> Result<()> {
    let mut next = record.clone();
    match &record.state {
        // A capture that left its sandbox running has no stop to wait for.
        State::Captured if record.keep_running => next.state = State::Ready,
        State::Captured => {
            let instance = context.store.find_instance(record.instance)?;
            // A restore starts only an instance observed stopped, which
            // can trail the worker's termination proof by a command.
            if instance.attempt == record.source_attempt
                && instance.observed.ended()
                && context.store.restart_ready(&instance)?
            {
                next.state = State::Ready;
            }
        }
        State::Restoring { attempt: None, .. } => {
            let instance = context.store.find_instance(record.instance)?;
            let stopped = instance.observed.ended() && context.store.restart_ready(&instance)?;
            if !stopped && !context.store.worker_lost(instance.worker)? {
                return Ok(());
            }

            match context.store.start_restore(record.id, context.wall) {
                Err(error) if !error.is_infrastructure() => {
                    next.last_error = Some(reason::of(&error));
                    next.state = State::Ready;
                }
                started => return Ok(started?),
            }
        }
        State::Restoring {
            attempt: Some(attempt),
            ..
        } => {
            let instance = context.store.find_instance(record.instance)?;
            if instance.attempt != *attempt {
                return Err(Error::corrupt(
                    "checkpoint restore attempt changed outside its lifecycle owner",
                ));
            }
            match &instance.observed {
                // A program that never gets ready must not hold the sandbox.
                ObservedState::Running { .. } => {
                    next.state = State::Ready;
                    next.last_error = None;
                }
                ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason } => {
                    next.last_error = Some(reason.clone());
                    next.state = State::Ready;
                }
                ObservedState::Stopped { .. } => {
                    next.last_error = Some("the sandbox stopped before it ran again".into());
                    next.state = State::Ready;
                }
                interrupted @ ObservedState::Interrupted { .. } => {
                    next.last_error = Some(interrupted.to_string());
                    next.state = State::Ready;
                }
                _ => {}
            }
        }
        State::Creating
        | State::Sealing
        | State::Deleting
        | State::Ready
        | State::Failed { .. }
        | State::Deleted => {}
    }

    if next != *record {
        context.store.observe_checkpoint(&next, context.wall)?;
    }
    Ok(())
}

pub fn poll_worker(root: &StateRoot, keys: &dyn Keys, journal: &mut WorkerJournal) -> Result<()> {
    for record in journal.list_checkpoint_work()? {
        let mut next = record.clone();
        match &record.state {
            State::Creating | State::Sealing => capture_or_explain(root, keys, &mut next),
            State::Deleting => {
                if let Err(error) = delete(root, &mut next) {
                    next.last_error = Some(reason::truncate(&format!(
                        "the checkpoint's files could not be deleted: {}",
                        error.report()
                    )));
                }
            }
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

// Whether a supervisor still writes the checkpoint.
fn being_written(root: &StateRoot, record: &Checkpoint) -> Result<bool> {
    let attempt = root.attempt(record.source_attempt);
    let intent = capsid_host::read_record_optional::<CaptureIntent>(&attempt.checkpoint_intent())?;
    if intent.is_none_or(|intent| intent.id != record.id) {
        return Ok(false);
    }

    match Snapshot::load(root, record.source_attempt)? {
        Some(snapshot) => Ok(snapshot.supervisor.is_live(&capsid_host::boot_id()?)?),
        None => Ok(false),
    }
}

fn delete(root: &StateRoot, record: &mut Checkpoint) -> Result<()> {
    let written = being_written(root, record)?;
    // A sandbox that stops for its capture needs it to go on.
    if written && !record.keep_running {
        return Ok(());
    }

    checkpoint::discard(root, record.id)?;
    if written {
        // Its supervisor gives up once it finds the files gone.
        return Ok(());
    }

    record.manifest = None;
    record.state = State::Deleted;
    Ok(())
}

fn capture(root: &StateRoot, keys: &dyn Keys, record: &mut Checkpoint) -> Result<()> {
    let attempt = root.attempt(record.source_attempt);
    let failure =
        capsid_host::read_record_optional::<CaptureFailure>(&attempt.checkpoint_failure())?
            .filter(|failure| failure.checkpoint == record.id);
    if let Some(failure) = failure {
        record.last_error = Some(failure.error.clone());
        record.state = State::Failed {
            error: failure.error,
            source_running: failure.source_resumed,
            busy: failure.busy,
        };
        return Ok(());
    }

    let done = capsid_host::read_record_optional::<CaptureDone>(&attempt.checkpoint_captured())?
        .filter(|done| done.checkpoint == record.id);
    if done.is_some() {
        conclude(
            root,
            record,
            "the capture left no verified complete checkpoint",
            true,
        );
        return Ok(());
    }

    if record.state == State::Creating && record.keep_running {
        let copy = opened::directory(root, record.id);
        if copy.join(MANIFEST).try_exists()? {
            record.manifest = Some(verified_manifest(root, record, &copy)?);
            record.state = State::Sealing;
            record.last_error = None;
            return Ok(());
        }
    }

    let snapshot = Snapshot::load(root, record.source_attempt)?
        .ok_or_else(|| Error::not_found("the checkpoint's source has no supervisor snapshot"))?;
    let boot = capsid_host::boot_id()?;
    let terminated = snapshot.supervisor.boot != boot
        || match &snapshot.runtime {
            ProcessState::Exited { .. } | ProcessState::NotStarted => true,
            ProcessState::Running { process } => !capsid_host::process_is_live(process)?,
            ProcessState::Starting => false,
        };
    if terminated {
        conclude(
            root,
            record,
            "source terminated without a verified complete checkpoint",
            false,
        );
    } else if !snapshot.supervisor.is_live(&boot)? {
        record.last_error = Some("source supervisor is unavailable; waiting for owned VMM termination before checkpoint recovery".into());
        let config = SupervisorConfig::load(root, record.source_attempt)?;
        if config.instance != record.instance {
            return Err(Error::corrupt(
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
                page_cache: record.page_cache,
            },
        )?;
    }
    Ok(())
}

// Takes over what an ended capture left, or keeps why it can't be used.
fn conclude(root: &StateRoot, record: &mut Checkpoint, refusal: &str, source_running: bool) {
    match verified_manifest(root, record, &root.checkpoint(record.id)) {
        Ok(manifest) => {
            record.manifest = Some(manifest);
            record.state = State::Captured;
            record.last_error = None;
        }
        Err(error) => {
            if let Err(error) = checkpoint::discard(root, record.id) {
                diagnostic::warning!(
                    "files of the failed checkpoint {} are left: {}",
                    record.id,
                    error.report()
                );
            }

            let error = reason::truncate(&format!("{refusal}: {}", error.report()));
            record.last_error = Some(error.clone());
            record.state = State::Failed {
                error,
                source_running,
                busy: false,
            };
        }
    }
}

// The manifest in `directory`, which has the checkpoint's sealed files or its
// opened copy.
fn verified_manifest(root: &StateRoot, record: &Checkpoint, directory: &Path) -> Result<Manifest> {
    let manifest: Manifest = capsid_host::read_json(&directory.join(MANIFEST))?;
    if manifest.id != record.id
        || manifest.instance != record.instance
        || manifest.source_attempt != record.source_attempt
    {
        return Err(Error::corrupt(
            "checkpoint manifest changed its accepted owner",
        ));
    }

    let config = SupervisorConfig::load(root, record.source_attempt)?;
    if !config.spec.continues(&manifest.spec) {
        return Err(Error::corrupt(
            "checkpoint manifest changed instance configuration",
        ));
    }

    verify_manifest(&manifest, directory, &config)?;
    Ok(manifest)
}
