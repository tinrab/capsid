use capsid_core::ErrorReport as _;
use capsid_database::{Result, StoreError};
use capsid_model::{
    CheckpointId, Instance, InstanceId, NodeId, RequestId, SleepCopy, checkpoint,
    relocation::VolumeMove,
    standby::{STANDBY_AFTER_MS, Standby},
    time::UnixMillis,
    volume,
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, checkpoints, drain, failure,
    instances::{self, update_instance},
    placement,
    projects::quota,
    relocations,
    volumes::{self, references, spares},
};

// Gives up the copies of what a sandbox sleeps in, if it has some.
pub(crate) fn discard(
    connection: &Connection,
    instance: &mut Instance,
    now: UnixMillis,
) -> Result<()> {
    let Some(sleep) = &mut instance.sleep else {
        return Ok(());
    };
    sleep.standby_error = None;
    if let Some(standby) = sleep.standby.take() {
        for to in standby.volumes.iter().filter_map(|volume| volume.to) {
            spares::discard(connection, to, now)?;
        }

        checkpoints::copy_to(connection, sleep.checkpoint, None)?;
    }
    Ok(())
}

impl ControllerStore {
    // The sandboxes that have slept for long enough to get a standby, and have
    // none.
    pub fn standbys_wanted(&self, now: UnixMillis) -> Result<Vec<Instance>> {
        let mut wanted = Vec::new();
        for instance in self.list_asleep()? {
            let due = instance.spec.standby != Standby::None
                && instance.sleep.as_ref().is_some_and(|sleep| {
                    sleep.standby.is_none() && sleep.since.after(STANDBY_AFTER_MS).reached_by(now)
                });
            if due
                && relocations::moving(&self.connection, instance.id)?.is_none()
                && placement::admitted(placement::admit_node(&self.connection, instance.worker))?
            {
                wanted.push(instance);
            }
        }
        Ok(wanted)
    }

    // Has `node` copy what a sandbox sleeps in.
    pub fn prepare_standby(&mut self, id: InstanceId, node: NodeId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        let mut copies = Vec::with_capacity(instance.spec.mounts.len());
        for mount in &instance.spec.mounts {
            let volume = volumes::find(&tx, mount.volume)?;
            if !references::movable(&tx, &volume, Some(id))? {
                return Err(StoreError::busy(format!(
                    "something else uses volume {}, or it is moving",
                    volume.spec.name
                )));
            }

            copies.push(volume);
        }

        let Some(sleep) = &mut instance.sleep else {
            return Err(StoreError::busy("the sandbox is awake"));
        };
        let record = checkpoints::find(&tx, sleep.checkpoint)?;
        if !matches!(record.state, checkpoint::State::Ready) || sleep.standby.is_some() {
            return Err(StoreError::busy(
                "the sandbox is waking, or has a standby already",
            ));
        }

        quota::admit(
            &tx,
            self.home,
            instance.project,
            &quota::standby(&record, &copies),
        )?;
        checkpoints::copy_to(&tx, record.id, Some(node))?;
        let mut moves = Vec::with_capacity(copies.len());
        for volume in copies {
            let from = volume.id;
            let request_id = RequestId::new();
            let spare = spares::prepare(&tx, volume, request_id, node, now)?;
            moves.push(VolumeMove {
                from,
                request_id,
                to: Some(spare.id),
                restored: None,
            });
        }

        sleep.standby_error = None;
        sleep.standby = Some(SleepCopy {
            node,
            volumes: moves,
            whole_since: None,
        });
        update_instance(&tx, &instance, now)?;
        tx.commit()
    }

    // Keeps why a sandbox has no standby where `inspect` shows it.
    pub fn explain_standby(
        &mut self,
        id: InstanceId,
        reason: String,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        let Some(sleep) = &mut instance.sleep else {
            return Ok(());
        };
        if sleep.standby.is_none() && sleep.standby_error.as_ref() != Some(&reason) {
            sleep.standby_error = Some(reason);
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
        }
        Ok(())
    }

    // Follows the standbys: marks those that are whole, and drops those that
    // can't take over any more.
    pub fn advance_standbys(&mut self, now: UnixMillis) -> Result<()> {
        for instance in self.list_asleep()? {
            self.advance_standby(&instance, now)?;
        }
        Ok(())
    }

    pub(crate) fn advance_standby(&mut self, instance: &Instance, now: UnixMillis) -> Result<()> {
        let Some(sleep) = instance.sleep.as_ref().filter(|_| instance.asleep()) else {
            return Ok(());
        };
        let Some(standby) = &sleep.standby else {
            return Ok(());
        };
        match self.standby_state(instance, sleep.checkpoint, standby) {
            Ok(whole) if whole == standby.whole_since.is_some() => Ok(()),
            Ok(whole) => self.mark_standby(instance.id, whole.then_some(now), now),
            Err(error) if error.is_infrastructure() => Err(error),
            Err(error) => {
                let tx = self.connection.write()?;
                let mut instance = instances::find(&tx, instance.id)?;
                discard(&tx, &mut instance, now)?;
                if let Some(sleep) = &mut instance.sleep {
                    sleep.standby_error = Some(error.report().to_string());
                }

                update_instance(&tx, &instance, now)?;
                tx.commit()
            }
        }
    }

    // Whether a standby is whole; an error says why it is of no more use.
    fn standby_state(
        &self,
        instance: &Instance,
        checkpoint: CheckpointId,
        standby: &SleepCopy,
    ) -> Result<bool> {
        let node = standby.node;
        if failure::lost(&self.connection, node)? {
            return Err(StoreError::conflict("the standby's worker was lost"));
        }

        if drain::draining(&self.connection, node)?.is_some() {
            return Err(StoreError::conflict("the standby's worker is draining"));
        }

        for mount in &instance.spec.mounts {
            let volume = volumes::find(&self.connection, mount.volume)?;
            if volume.state == volume::State::Ready
                && !references::unshared(&self.connection, volume.id, Some(instance.id))?
            {
                return Err(StoreError::conflict(format!(
                    "something else uses volume {} now",
                    volume.spec.name
                )));
            }
        }
        Ok(self.volumes_copied(&standby.volumes)?
            && self.checkpoint_copied(checkpoint, node)?.unwrap_or(false))
    }

    fn mark_standby(
        &mut self,
        id: InstanceId,
        whole_since: Option<UnixMillis>,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if let Some(standby) = instance
            .sleep
            .as_mut()
            .and_then(|sleep| sleep.standby.as_mut())
        {
            standby.whole_since = whole_since;
            update_instance(&tx, &instance, now)?;
            tx.commit()?;
        }
        Ok(())
    }
}
