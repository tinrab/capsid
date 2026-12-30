pub(crate) mod standby;

use std::time::Instant;

use capsid_core::{ErrorReport as _, millis};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, NodeId, ObservedState, Operation, OperationKind, RequestId,
    Sleep, SleepReason, StartupStage,
    checkpoint::{Checkpoint, CreateRequest, Purpose, State},
    placement::Class,
    private_network::Sleeper,
    relocation::Relocation,
    restart::Phase,
    time::UnixMillis,
};
use capsid_placement::Candidate;
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, checkpoints,
        instances::{self, find_operation_for_request, get_operation_for_request, update_instance},
        placement::{self, Waking},
        projects::quota,
        relocations,
        waiting::Waiting,
    },
    scope::Scope,
};

// The sandboxes that may sleep or are asleep.
const LIST_SLEEPERS: &str = "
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

// A sandbox at rest that can't wake on its own worker now.
#[derive(Debug)]
pub struct Displaced {
    pub reason: String,

    // Its place in the queue, if it waits for room there.
    entry: Option<Waiting>,
}

// The request that wakes a sandbox from the checkpoint it sleeps in, the
// same for every caller, so concurrent wakes are one restore.
pub(crate) fn wake_request(record: &Checkpoint) -> RequestId {
    RequestId::derived(record.create_request, "wake")
}

fn discard_request(record: &Checkpoint) -> RequestId {
    RequestId::derived(record.create_request, "discard")
}

pub(crate) fn lifetime_ended(instance: &Instance, now: UnixMillis) -> bool {
    instance
        .lifetime_ends_at
        .is_some_and(|ends| ends.reached_by(now))
}

// Takes a sandbox out of its sleep when what it sleeps in is gone.
pub(crate) fn forget(
    connection: &Connection,
    instance: &mut Instance,
    now: UnixMillis,
) -> Result<()> {
    if instance.sleep.is_none() {
        return Ok(());
    }

    checkpoints::forget_in_place(connection, instance.id)?;
    standby::discard(connection, instance, now)?;
    instance.sleep = None;
    instance.restart.phase = Phase::initial(instance.spec.restart);
    if instance.desired == DesiredState::Running {
        instance.desired = DesiredState::Stopped;
    }
    Ok(())
}

// The caller writes the instance, together with what follows from the end.
fn end_sleep(
    connection: &Connection,
    instance: &mut Instance,
    error: Option<String>,
    now: UnixMillis,
) -> Result<()> {
    standby::discard(connection, instance, now)?;
    instance.sleep = None;
    instance.sleep_error = error;
    Ok(())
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

        if reason != SleepReason::Moving && relocations::under_way(&tx, id)?.is_some() {
            return Err(StoreError::busy(format!(
                "sandbox {} is moving to another worker",
                instance.spec.name
            )));
        }

        // A move's checkpoint is gone once it has landed, and one that has to
        // sleep for others or for its host can't choose to do without.
        if matches!(reason, SleepReason::Idle | SleepReason::Requested) {
            quota::admit(
                &tx,
                self.home,
                instance.project,
                &quota::capture_estimate(&instance.spec, &[]),
            )?;
        }

        let record = checkpoints::insert(
            &tx,
            &CreateRequest {
                request_id: RequestId::derived(request, "sleep"),
                instance: id.to_string(),
                name: None,
                keep_running: false,
                page_cache: None,
            },
            &instance,
            None,
            match reason {
                SleepReason::Idle => Purpose::Idle,
                SleepReason::Requested => Purpose::Sleep,
                SleepReason::Pressure => Purpose::Pressure,
                SleepReason::Displaced => Purpose::Displaced,
                SleepReason::Moving => Purpose::Move,
                SleepReason::Reboot => Purpose::Reboot,
            },
            now,
        )?;
        let mut instance = instances::find(&tx, id)?;
        instance.sleep = Some(Sleep {
            checkpoint: record.id,
            since: now,
            reason,
            standby: None,
            standby_error: None,
        });
        instance.sleep_error = None;
        update_instance(&tx, &instance, now)?;
        tx.commit()?;
        Ok(instance)
    }

    // Restores a sleeping sandbox once its checkpoint is ready; a restore
    // that can't start discards the checkpoint, and the sandbox goes on without.
    // One whose lifetime ended stays stopped, without its checkpoint, and one
    // that its project has no quota for stays asleep.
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

        // It wakes on the worker it moves to.
        if let Some(moving) = relocations::under_way(&self.connection, id)? {
            let woken = Relocation {
                wake: true,
                ..moving.clone()
            };
            self.advance_relocation(&moving, &woken)?;
            return Ok(Wake::Waking(None));
        }

        // A checkpoint is ready only once its sandbox's attempt has ended.
        if !matches!(record.state, State::Ready) {
            return Ok(Wake::Waking(None));
        }

        if lifetime_ended(&instance, now) {
            self.forget_sleep(&instance, &record, None, now)?;
            return Ok(Wake::Awake);
        }

        self.admit_wake(&instance)?;
        if let Err(error) = self.restore_idle_checkpoint(record.id, request, now) {
            // Another operation of the sandbox ends first; the next call
            // tries again.
            if error.is_busy() {
                return Ok(Wake::Waking(None));
            }

            let operation =
                self.go_on_without(&instance, &record, error.report().to_string(), now)?;
            return Ok(Wake::Waking(operation));
        }

        self.waiting.forget(request);
        self.explain_sleep(id, None, now)?;
        let operation = get_operation_for_request(&self.connection, request)?;
        Ok(Wake::Waking(operation))
    }

    // Why a sandbox at rest in its checkpoint can't wake on its own worker now,
    // if it can't.
    pub fn displaced(
        &mut self,
        instance: &Instance,
        class: Class,
        candidates: &[Candidate],
        now: UnixMillis,
    ) -> Result<Option<Displaced>> {
        let Some(record) = checkpoints::resumable(&self.connection, instance)?
            .filter(|record| matches!(record.state, State::Ready))
        else {
            return Ok(None);
        };
        if lifetime_ended(instance, now)
            || relocations::under_way(&self.connection, instance.id)?.is_some()
        {
            return Ok(None);
        }

        self.admit_wake(instance)?;
        let worker = instance.worker;
        if !candidates.iter().any(|candidate| candidate.node == worker) {
            return Ok(Some(Displaced {
                reason: format!("worker {worker} can't be reached"),
                entry: None,
            }));
        }

        let admission = placement::admit_node(&self.connection, worker);
        if let Some(refusal) = placement::refusal(admission)? {
            return Ok(Some(Displaced {
                reason: refusal.report().to_string(),
                entry: None,
            }));
        }

        let request = wake_request(&record);
        let waited = match &instance.sleep {
            Some(sleep) if sleep.reason == SleepReason::Displaced => Some(sleep.since),
            _ => self.waiting.since(request),
        };
        let waking = Waking {
            request,
            class,
            since: waited.unwrap_or(now),
            missing_mib: self
                .commits()
                .loads()
                .shortage(worker, Instant::now())
                .missing_mib,
        };
        // It may find room elsewhere now.
        self.waiting.forget(request);
        let entry = placement::admit_wake(&self.connection, instance, waking, candidates, now)?;
        Ok(entry.map(|entry| Displaced {
            reason: StoreError::unplaced(entry.refusal.clone())
                .report()
                .to_string(),
            entry: Some(entry),
        }))
    }

    // Queues a sandbox that finds no room elsewhere either.
    pub fn await_room(&mut self, displaced: Displaced) {
        if let Some(entry) = displaced.entry {
            self.waiting.refused(entry);
        }
    }

    // Whether the project has quota for the sandbox to run.
    fn admit_wake(&self, instance: &Instance) -> Result<()> {
        if instance.returns_after_reboot()
            || quota::is_child_instance(&self.connection, instance.id)?
        {
            return Ok(());
        }
        quota::admit(
            &self.connection,
            self.home,
            instance.project,
            &quota::started(&instance.spec),
        )
    }

    // Boots a sandbox whose checkpoint can't bring it back. After a reboot
    // nobody asked for it, so its restart policy decides, as if it had not slept.
    fn go_on_without(
        &mut self,
        instance: &Instance,
        record: &Checkpoint,
        error: String,
        now: UnixMillis,
    ) -> Result<Option<Operation>> {
        if instance.returns_after_reboot() {
            let tx = self.connection.write()?;
            let mut instance = instances::find(&tx, instance.id)?;
            checkpoints::drop_sleep(&tx, record.id)?;
            end_sleep(&tx, &mut instance, Some(error), now)?;
            instance.observed = ObservedState::Interrupted { outcome: None };
            instances::watch_ended(&tx, &mut instance)?;
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
            return Ok(None);
        }

        self.forget_sleep(instance, record, Some(error), now)?;
        let boot = RequestId::derived(wake_request(record), "boot");
        self.service_request(instance.id, boot, OperationKind::Start, now)
            .map(Some)
    }

    pub fn list_asleep(&self) -> Result<Vec<Instance>> {
        let mut sleepers: Vec<Instance> = records::list(&self.connection, LIST_SLEEPERS, [])?;
        sleepers.retain(Instance::asleep);
        Ok(sleepers)
    }

    // The sandboxes on `node` whose published ports it holds while they sleep.
    // One that wakes is among them until its restore settles.
    pub(crate) fn sleeping_publishers(&self, node: NodeId) -> Result<Vec<Sleeper>> {
        Ok(
            records::list::<Instance>(&self.connection, LIST_SLEEPERS, [])?
                .into_iter()
                .filter(|instance| {
                    instance.worker == node
                        && instance.sleep.is_some()
                        && instance.publisher.is_none()
                        && !instance.spec.published_ports.is_empty()
                })
                .map(|instance| Sleeper {
                    instance: instance.id,
                    arrived: if instance.arrived {
                        instance.spec.published_ports
                    } else {
                        Vec::new()
                    },
                })
                .collect(),
        )
    }

    // Keeps why a sandbox can't sleep or wake where `inspect` shows it.
    pub fn explain_sleep(
        &mut self,
        id: InstanceId,
        error: Option<String>,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if instance.sleep_error != error {
            instance.sleep_error = error;
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
        }
        Ok(())
    }

    // The stop that captures the sandbox into the checkpoint it sleeps in.
    pub fn sleep_operation(&self, sleep: &Sleep) -> Result<Operation> {
        let record = self.find_checkpoint(sleep.checkpoint)?;
        find_operation_for_request(&self.connection, record.create_request)
    }

    // Lets a sleeping sandbox be stopped or removed as a stopped one is: its
    // checkpoint goes, and the next start boots it afresh.
    pub fn discard_sleep(&mut self, id: InstanceId, now: UnixMillis) -> Result<()> {
        let instance = instances::find(&self.connection, id)?;
        let Some(sleep) = &instance.sleep else {
            return Ok(());
        };
        self.check_still(id)?;
        let record = self.find_checkpoint(sleep.checkpoint)?;
        if record.state.busy() {
            return Err(StoreError::busy(format!(
                "sandbox {} is falling asleep or waking; try again once it has",
                instance.spec.name
            )));
        }
        self.forget_sleep(&instance, &record, None, now)
    }

    // The checkpoint went with its worker, or is missing there after a restore, so
    // the sandbox failed as a running one would.
    pub(crate) fn lose_sleep(
        &mut self,
        id: InstanceId,
        reason: &str,
        now: UnixMillis,
    ) -> Result<Instance> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        forget(&tx, &mut instance, now)?;
        instance.observed = ObservedState::Failed {
            stage: StartupStage::Application,
            category: None,
            reason: reason.to_owned(),
        };
        update_instance(&tx, &instance, now)?;
        tx.commit()?;
        Ok(instance)
    }

    fn forget_sleep(
        &mut self,
        instance: &Instance,
        record: &Checkpoint,
        error: Option<String>,
        now: UnixMillis,
    ) -> Result<()> {
        if matches!(record.state, State::Ready) {
            self.remove_checkpoint(record.id, discard_request(record), now)?;
        }
        self.end_sleep(instance.id, error, now)
    }

    // Follows each sleep to its end, and puts to sleep the sandboxes idle for
    // their `sleep_after`, by the busy times their workers reported. A sandbox
    // that fails to sleep keeps the reason and is idle afresh.
    pub fn advance_sleep(&mut self, now: UnixMillis, instant: Instant) -> Result<()> {
        let sleepers: Vec<Instance> = records::list(&self.connection, LIST_SLEEPERS, [])?;
        for instance in sleepers {
            self.in_scope(Scope::Project(instance.project), |store| {
                store.advance_sleeper(&instance, now, instant)
            })?;
        }
        Ok(())
    }

    fn advance_sleeper(
        &mut self,
        instance: &Instance,
        now: UnixMillis,
        instant: Instant,
    ) -> Result<()> {
        if let Some(sleep) = &instance.sleep {
            return self.settle_sleep(instance, sleep, now);
        }

        let Some(after) = instance.spec.sleep_after_ms else {
            return Ok(());
        };
        let running = instance.desired == DesiredState::Running
            && matches!(instance.observed, ObservedState::Running { .. });
        let commits = self.commits();
        let loads = commits.loads();
        let Some(busy) = loads.busy_at(instance.attempt, instant).filter(|_| running) else {
            return Ok(());
        };
        if millis(now.duration_since(busy)) < after {
            return Ok(());
        }

        self.send_to_sleep(instance, SleepReason::Idle, now)
    }

    // Puts a sandbox to sleep that didn't ask for it.
    pub(crate) fn send_to_sleep(
        &mut self,
        instance: &Instance,
        reason: SleepReason,
        now: UnixMillis,
    ) -> Result<()> {
        let request = RequestId::internal();
        if let Err(error) = self.sleep_instance(instance.id, request, reason, now) {
            self.commits().loads().touch(instance.attempt, now);
            // One that only has to wait for something else isn't failing.
            if !error.is_busy() {
                self.explain_sleep(instance.id, Some(error.report().to_string()), now)?;
            }
        }
        Ok(())
    }

    // A capture that failed, or a wake that finished, ends the sleep; the
    // checkpoint of a finished wake has no more use, nor has that of a
    // sandbox whose lifetime ended while it slept.
    fn settle_sleep(&mut self, instance: &Instance, sleep: &Sleep, now: UnixMillis) -> Result<()> {
        let record = match self.find_checkpoint(sleep.checkpoint) {
            Ok(record) => record,
            Err(error) if error.is_not_found() => {
                return self.end_sleep(instance.id, None, now);
            }
            Err(error) => return Err(error),
        };
        // A move brings the sandbox back if it doesn't wake on its new worker.
        if matches!(record.state, State::Ready)
            && relocations::under_way(&self.connection, instance.id)?.is_some()
        {
            return Ok(());
        }

        match &record.state {
            State::Deleted => self.end_sleep(instance.id, None, now),
            State::Failed {
                error,
                busy,
                source_running,
            } => {
                // What is left of its attempt ends first.
                if !source_running && !instance.observed.ended() {
                    return Ok(());
                }

                self.commits().loads().touch(instance.attempt, now);
                let tx = self.connection.write()?;
                let mut instance = instances::find(&tx, instance.id)?;
                end_sleep(&tx, &mut instance, (!busy).then(|| error.clone()), now)?;
                // It was awake until then, so its restart policy decides.
                if !source_running && sleep.reason != SleepReason::Moving {
                    instances::watch_ended(&tx, &mut instance)?;
                }

                update_instance(&tx, &instance, now)?;
                tx.commit()
            }
            State::Ready if instance.attempt != record.source_attempt => match &record.last_error {
                Some(error) if instance.desired == DesiredState::Stopped => {
                    // What the restore left must end before the boot.
                    if instance.observed.ended() {
                        self.go_on_without(instance, &record, error.clone(), now)?;
                    }
                    Ok(())
                }
                error => self.forget_sleep(instance, &record, error.clone(), now),
            },
            State::Ready if instance.asleep() && lifetime_ended(instance, now) => {
                self.forget_sleep(instance, &record, None, now)
            }
            _ => Ok(()),
        }
    }

    fn end_sleep(&mut self, id: InstanceId, error: Option<String>, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        end_sleep(&tx, &mut instance, error, now)?;
        update_instance(&tx, &instance, now)?;
        tx.commit()
    }
}

#[cfg(test)]
mod tests;
