use std::time::Instant;

use capsid_core::{Category, millis};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, Operation, OperationKind, RequestId, Sleep,
    SleepReason,
    checkpoint::{Checkpoint, CreateRequest, State},
    time::UnixMillis,
};

use crate::{
    controller::{
        ControllerStore, checkpoints,
        instances::{self, find_operation_for_request, get_operation_for_request, update_instance},
        projects::quota,
    },
    scope::Scope,
};

// The sandboxes that may sleep or are asleep.
const SLEEPERS: &str = "
    SELECT record FROM instances
    WHERE state <> 'removed' AND (
        json_extract(record, '$.spec.sleep_after_ms') IS NOT NULL
        OR json_extract(record, '$.sleep') IS NOT NULL
    )
    ORDER BY rowid";

// What a call that found a sleeping sandbox waits for.
#[derive(Debug, Clone)]
pub enum Wake {
    Awake,

    // The restore's operation, once it is asked for.
    Waking(Option<Operation>),
}

// The request that wakes a sandbox from the checkpoint it sleeps in, the
// same for every caller, so concurrent wakes are one restore.
fn wake_request(record: &Checkpoint) -> RequestId {
    RequestId::derived(record.create_request, "wake")
}

fn discard_request(record: &Checkpoint) -> RequestId {
    RequestId::derived(record.create_request, "discard")
}

fn lifetime_ended(instance: &Instance, now: UnixMillis) -> bool {
    instance
        .lifetime_ends
        .is_some_and(|ends| ends.reached_by(now))
}

impl ControllerStore {
    // Captures a running sandbox in an in-place checkpoint, which stops it.
    // One falling asleep or asleep stays as it is; one that woke ends that
    // sleep first.
    pub fn sleep_instance(
        &mut self,
        id: InstanceId,
        request: RequestId,
        reason: SleepReason,
        now: UnixMillis,
    ) -> Result<Instance> {
        let instance = instances::find(&self.connection, id)?;
        if let Some(sleep) = &instance.sleep {
            if instance.desired == DesiredState::Stopped {
                return Ok(instance);
            }

            self.settle_sleep(&instance, sleep, now)?;
        }

        let tx = self.connection.write()?;
        let instance = instances::find(&tx, id)?;
        if instance.sleep.is_some() {
            return Err(StoreError::busy(format!(
                "sandbox {} is still waking; try again once it has",
                instance.spec.name
            )));
        }

        quota::admit(
            &tx,
            self.home,
            instance.project,
            &quota::capture_estimate(&instance.spec, &[]),
        )?;
        let record = checkpoints::insert(
            &tx,
            &CreateRequest {
                request_id: RequestId::derived(request, "sleep"),
                instance: id.to_string(),
                name: None,
                keep_running: false,
            },
            &instance,
            None,
            true,
        )?;
        let mut instance = instances::find(&tx, id)?;
        instance.sleep = Some(Sleep {
            checkpoint: record.id,
            since: now,
            reason,
        });
        instance.sleep_error = None;
        update_instance(&tx, &instance)?;
        tx.commit()?;
        Ok(instance)
    }

    // Restores a sleeping sandbox once its checkpoint is ready; a restore
    // that can't start discards the checkpoint and boots the sandbox afresh.
    // One whose lifetime ended stays stopped, without its checkpoint.
    pub fn wake_instance(&mut self, id: InstanceId, now: UnixMillis) -> Result<Wake> {
        let instance = instances::find(&self.connection, id)?;
        let Some(sleep) = &instance.sleep else {
            return Ok(Wake::Awake);
        };
        let record = self.find_checkpoint(sleep.checkpoint)?;
        let request = wake_request(&record);
        if instance.desired != DesiredState::Stopped {
            let operation = get_operation_for_request(&self.connection, request)?;
            return Ok(Wake::Waking(operation));
        }

        // A checkpoint is ready only once its sandbox's attempt has ended.
        if !matches!(record.state, State::Ready) {
            return Ok(Wake::Waking(None));
        }

        if lifetime_ended(&instance, now) {
            self.forget_sleep(&instance, &record, None)?;
            return Ok(Wake::Awake);
        }

        if let Err(error) = self.restore_idle_checkpoint(record.id, request) {
            // Another operation of the sandbox ends first; the next call
            // tries again.
            if error.category() == Category::Busy {
                return Ok(Wake::Waking(None));
            }

            self.forget_sleep(&instance, &record, Some(error.to_string()))?;
            let boot = RequestId::derived(request, "boot");
            let operation = self.request_operation(id, boot, OperationKind::Start)?;
            return Ok(Wake::Waking(Some(operation)));
        }

        let operation = get_operation_for_request(&self.connection, request)?;
        Ok(Wake::Waking(operation))
    }

    // The stop that captures the sandbox into the checkpoint it sleeps in.
    pub fn sleep_operation(&self, sleep: &Sleep) -> Result<Operation> {
        let record = self.find_checkpoint(sleep.checkpoint)?;
        find_operation_for_request(&self.connection, record.create_request)
    }

    // Lets a sleeping sandbox be stopped or removed as a stopped one is: its
    // checkpoint goes, and the next start boots it afresh.
    pub fn discard_sleep(&mut self, id: InstanceId) -> Result<()> {
        let instance = instances::find(&self.connection, id)?;
        let Some(sleep) = &instance.sleep else {
            return Ok(());
        };
        let record = self.find_checkpoint(sleep.checkpoint)?;
        if record.state.busy() {
            return Err(StoreError::busy(format!(
                "sandbox {} is falling asleep or waking; try again once it has",
                instance.spec.name
            )));
        }
        self.forget_sleep(&instance, &record, None)
    }

    fn forget_sleep(
        &mut self,
        instance: &Instance,
        record: &Checkpoint,
        error: Option<String>,
    ) -> Result<()> {
        if matches!(record.state, State::Ready) {
            self.remove_checkpoint(record.id, discard_request(record))?;
        }
        self.end_sleep(instance.id, error)
    }

    // Follows each sleep to its end, and puts to sleep the sandboxes idle
    // for their `sleep_after`, by the busy times their workers reported. A
    // sandbox that fails to sleep keeps the reason and is idle afresh.
    pub fn advance_sleep(&mut self, wall: UnixMillis, now: Instant) -> Result<()> {
        let scope = self.scope;
        let sleepers: Vec<Instance> = records::list(&self.connection, SLEEPERS, [])?;
        for instance in sleepers {
            self.set_scope(Scope::Project(instance.project));
            let advanced = self.advance_sleeper(&instance, wall, now);
            self.set_scope(scope);
            advanced?;
        }
        Ok(())
    }

    fn advance_sleeper(
        &mut self,
        instance: &Instance,
        wall: UnixMillis,
        now: Instant,
    ) -> Result<()> {
        if let Some(sleep) = &instance.sleep {
            return self.settle_sleep(instance, sleep, wall);
        }

        let Some(after) = instance.spec.sleep_after_ms else {
            return Ok(());
        };
        let running = instance.desired == DesiredState::Running
            && matches!(instance.observed, ObservedState::Running { .. });
        let commits = self.commits();
        let loads = commits.loads();
        let Some(busy) = loads.busy_at(instance.attempt, now).filter(|_| running) else {
            return Ok(());
        };
        if millis(wall.duration_since(busy)) < after {
            return Ok(());
        }

        let request = RequestId::internal();
        if let Err(error) = self.sleep_instance(instance.id, request, SleepReason::Idle, wall) {
            loads.touch(instance.attempt, wall);
            let tx = self.connection.write()?;
            let mut current = instances::find(&tx, instance.id)?;
            current.sleep_error = Some(error.to_string());
            update_instance(&tx, &current)?;
            tx.commit()?;
        }
        Ok(())
    }

    // A capture that failed, or a wake that finished, ends the sleep; the
    // checkpoint of a finished wake has no more use, nor has that of a
    // sandbox whose lifetime ended while it slept.
    fn settle_sleep(&mut self, instance: &Instance, sleep: &Sleep, now: UnixMillis) -> Result<()> {
        let record = match self.find_checkpoint(sleep.checkpoint) {
            Ok(record) => record,
            Err(error) if error.category() == Category::NotFound => {
                return self.end_sleep(instance.id, None);
            }
            Err(error) => return Err(error),
        };
        match &record.state {
            State::Deleted => self.end_sleep(instance.id, None),
            State::Failed { error, .. } => self.end_sleep(instance.id, Some(error.clone())),
            State::Ready if instance.attempt != record.source_attempt => {
                self.forget_sleep(instance, &record, record.last_error.clone())
            }
            State::Ready if instance.asleep() && lifetime_ended(instance, now) => {
                self.forget_sleep(instance, &record, None)
            }
            _ => Ok(()),
        }
    }

    fn end_sleep(&mut self, id: InstanceId, error: Option<String>) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        instance.sleep = None;
        instance.sleep_error = error;
        update_instance(&tx, &instance)?;
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
