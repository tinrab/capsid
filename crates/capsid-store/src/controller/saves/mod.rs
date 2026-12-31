pub(crate) mod takeover;

use capsid_authority::{Authority, ReplicatedConnection};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, RequestId,
    checkpoint::{self, CreateRequest, Purpose},
    standby::{Save, Saves, Standby, every_ms},
    time::UnixMillis,
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, checkpoints, drain, failure,
        instances::{self, update_instance},
        placement,
        projects::{policy, quota},
        relocations,
    },
    scope::Scope,
};

// The sandboxes that have a standby while they run, and those that still have
// a save.
const LIST_SAVED: &str = "
    SELECT record FROM instances
    WHERE state <> 'removed' AND (
        json_extract(record, '$.spec.standby') = 'always'
        OR json_extract(record, '$.saves') IS NOT NULL
    )
    ORDER BY rowid";

// A replica whose volumes were given up has another in its place.
const LIST_LEASED: &str = "
    SELECT json_extract(i.record, '$.attempt') FROM instances i
    WHERE i.node = ?1 AND i.state IN ('pending', 'running') AND (
        json_extract(i.record, '$.spec.standby') = 'always'
        OR json_extract(i.record, '$.spec.rebuild.leased') AND NOT EXISTS (
            SELECT 1 FROM json_each(i.record, '$.spec.mounts') mount
            JOIN volumes v ON v.id = json_extract(mount.value, '$.volume')
            WHERE json_extract(v.record, '$.spare')))
    ORDER BY i.rowid";

// The attempts on `node` that may run on, since no other worker can take them
// over before their leases end: a take-over comes no sooner than the grace after
// a record that the leader misses the worker, and here there is none. One that it
// misses gets no lease, since its sandboxes may be elsewhere by the time it hears.
pub fn leased(authority: &Authority, node: NodeId) -> Result<Vec<AttemptId>> {
    let connection = ReplicatedConnection::open_controller(authority)?;
    if failure::loss(&connection, node)?.is_some() || failure::lost(&connection, node)? {
        return Ok(Vec::new());
    }
    records::values(&connection, LIST_LEASED, [node])
}

fn list_saved(connection: &Connection) -> Result<Vec<Instance>> {
    records::list(connection, LIST_SAVED, [])
}

// Gives up the save that is taken or copied now, if there is one, for something
// that can't wait for it.
pub(crate) fn give_way(connection: &Connection, instance: &mut Instance) -> Result<()> {
    if let Some(next) = instance.saves.next.take() {
        checkpoints::drop_save(connection, next.checkpoint)?;
    }
    Ok(())
}

// Gives up all saves of a sandbox that won't go on from one.
pub(crate) fn discard(connection: &Connection, instance: &mut Instance) -> Result<()> {
    give_way(connection, instance)?;
    if let Some(latest) = instance.saves.latest.take() {
        checkpoints::drop_save(connection, latest.checkpoint)?;
    }

    instance.saves = Saves::default();
    Ok(())
}

// Whether `node` can keep a save, or an error that says why it can't.
fn check_save_worker(connection: &Connection, node: NodeId) -> Result<()> {
    if failure::lost(connection, node)? {
        return Err(StoreError::conflict("the save's worker was lost"));
    }

    if failure::unavailable(connection, node)?.is_some() {
        return Err(StoreError::conflict("the save's worker can't be reached"));
    }

    if drain::draining(connection, node)?.is_some() {
        return Err(StoreError::conflict("the save's worker is draining"));
    }
    Ok(())
}

// Whether the sandbox does what it was doing when its saves were taken, so that
// it may still go on from one.
fn goes_on(connection: &Connection, instance: &Instance) -> Result<bool> {
    Ok(instance.desired == DesiredState::Running
        || instance.saves.resuming
        || instance.sleep.is_some()
        || relocations::moving(connection, instance.id)?.is_some())
}

impl ControllerStore {
    // The running sandboxes whose next save is due.
    pub fn saves_due(&self, now: UnixMillis) -> Result<Vec<Instance>> {
        let mut due = Vec::new();
        for instance in list_saved(&self.connection)? {
            let saves = &instance.saves;
            if instance.spec.standby == Standby::Always
                && saves.next.is_none()
                && saves.due_at.is_none_or(|at| at.reached_by(now))
                && instance.desired == DesiredState::Running
                && instance.observed_ready()
                && instance.sleep.is_none()
                && relocations::moving(&self.connection, instance.id)?.is_none()
                && placement::admitted(placement::admit_node(&self.connection, instance.worker))?
                && policy::standby(&self.connection, instance.project)? == Standby::Always
            {
                due.push(instance);
            }
        }
        Ok(due)
    }

    // Captures a running sandbox, which goes on, and has `node` copy what was
    // captured.
    pub fn take_save(&mut self, id: InstanceId, node: NodeId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if instance.saves.next.is_some() {
            return Err(StoreError::busy("the sandbox is being saved already"));
        }

        let volumes = checkpoints::mounted_volumes(&tx, &instance)?;
        quota::admit(
            &tx,
            self.home,
            instance.project,
            &quota::save_estimate(&instance.spec, &volumes),
        )?;
        let record = checkpoints::insert(
            &tx,
            &CreateRequest {
                request_id: RequestId::internal(),
                instance: id.to_string(),
                name: None,
                keep_running: true,
                page_cache: None,
            },
            &instance,
            None,
            Purpose::Save,
            now,
        )?;
        checkpoints::copy_to(&tx, record.id, Some(node))?;
        instance.saves.next = Some(Save {
            checkpoint: record.id,
            node,
            taken_at: now,
        });
        update_instance(&tx, &instance, now)?;
        tx.commit()
    }

    // Keeps why a sandbox wasn't saved where `inspect` shows it, and tries again
    // later.
    pub fn explain_save(&mut self, id: InstanceId, error: String, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        let every = save_every_ms(&tx, &instance)?;
        give_way(&tx, &mut instance)?;
        instance.saves.failed(error, every, now);
        update_instance(&tx, &instance, now)?;
        tx.commit()
    }

    // The same for a sandbox that can't go on from its save yet.
    pub fn explain_resume(&mut self, id: InstanceId, error: String, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if instance.saves.error.as_ref() != Some(&error) {
            instance.saves.error = Some(error);
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
        }
        Ok(())
    }

    // Follows the saves there are: a newer one that is whole takes the place of
    // the last.
    pub fn advance_saves(&mut self, now: UnixMillis) -> Result<()> {
        for instance in list_saved(&self.connection)? {
            self.in_scope(Scope::Project(instance.project), |store| {
                store.advance_save(instance, now)
            })?;
        }
        Ok(())
    }

    fn advance_save(&mut self, old: Instance, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        // The sandbox goes on from it right now.
        if let Some(latest) = old.saves.latest
            && checkpoints::find(&tx, latest.checkpoint)?.state.busy()
        {
            return Ok(());
        }

        let mut instance = old.clone();
        let asleep_elsewhere = instance
            .sleep
            .as_ref()
            .is_some_and(|sleep| sleep.whole_standby().is_some());
        if asleep_elsewhere || !goes_on(&tx, &instance)? {
            discard(&tx, &mut instance)?;
        } else if policy::standby(&tx, instance.project)? < Standby::Always {
            discard(&tx, &mut instance)?;
            instance.saves.error =
                Some("the project's profiles no longer allow a standby while it runs".to_owned());
        } else {
            advance(&tx, &mut instance, now)?;
        }

        if instance != old {
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
        }
        Ok(())
    }
}

fn save_every_ms(connection: &Connection, instance: &Instance) -> Result<u64> {
    let shortest = policy::standby_every_ms(connection, instance.project)?;
    Ok(every_ms(instance.spec.standby_every_ms, shortest))
}

fn advance(connection: &Connection, instance: &mut Instance, now: UnixMillis) -> Result<()> {
    if let Some(latest) = instance.saves.latest {
        if failure::lost(connection, latest.node)? && latest.node != instance.worker {
            checkpoints::drop_save(connection, latest.checkpoint)?;
            instance.saves.latest = None;
        }

        // The next one goes to another worker, and doesn't wait.
        if instance.saves.failures == 0
            && latest.node != instance.worker
            && placement::refusal(check_save_worker(connection, latest.node))?.is_some()
        {
            instance.saves.due_at = None;
        }
    }

    let Some(next) = instance.saves.next else {
        return Ok(());
    };
    // The take-over decides once its own worker is gone.
    if failure::unavailable(connection, instance.worker)?.is_some() {
        return Ok(());
    }

    let record = checkpoints::find(connection, next.checkpoint)?;
    let copied = record.copy.as_ref().is_some_and(|copy| copy.whole);
    let error = match &record.state {
        checkpoint::State::Failed { error, .. } => Some(error.clone()),
        checkpoint::State::Ready if copied => None,
        checkpoint::State::Creating
        | checkpoint::State::Sealing
        | checkpoint::State::Captured
        | checkpoint::State::Ready
        | checkpoint::State::Restoring { .. } => {
            match placement::refusal(check_save_worker(connection, next.node))? {
                Some(refusal) => Some(refusal.to_string()),
                None => return Ok(()),
            }
        }
        checkpoint::State::Deleting | checkpoint::State::Deleted => {
            Some("the save was removed".to_owned())
        }
    };
    let every = save_every_ms(connection, instance)?;
    if let Some(error) = error {
        give_way(connection, instance)?;
        instance.saves.failed(error, every, now);
        return Ok(());
    }

    if let Some(latest) = instance.saves.latest {
        checkpoints::drop_save(connection, latest.checkpoint)?;
    }

    instance.saves = Saves {
        latest: Some(next),
        due_at: Some(now.after(every)),
        ..Saves::default()
    };
    Ok(())
}

#[cfg(test)]
mod tests;
