use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, Runtime, VolumeId,
    relocation::MoveRequest,
    volume::{Export, Moving, Purpose, Source, State, Volume, remote::CAPACITY},
};

use crate::{
    controller::{
        ControllerStore,
        instances::{self, update_instance},
        placement,
        volumes::{
            self,
            backups::reassign_backups,
            catalog::{RETAINED_ON_WORKER, Receipt},
            insert_volume, update_volume,
        },
        workloads,
    },
    receipts::{self, RequestKind},
};

const MOVING: &str = "
    SELECT record FROM volumes
    WHERE json_extract(record, '$.moving') IS NOT NULL ORDER BY rowid";

const MOUNTING: &str = "
    SELECT record FROM instances
    WHERE EXISTS (
        SELECT 1 FROM json_each(record, '$.spec.mounts')
        WHERE json_extract(value, '$.volume') = ?1
    )";

// Points the instances that mount a restored volume's old allocation at the
// new one.
fn remap_mounts(connection: &rusqlite::Connection, old: VolumeId, new: VolumeId) -> Result<()> {
    for mut instance in records::list::<Instance>(connection, MOUNTING, [old])? {
        for mount in &mut instance.spec.mounts {
            if mount.volume == old {
                mount.volume = new;
            }
        }

        update_instance(connection, &instance)?;
    }
    Ok(())
}

impl ControllerStore {
    // Whether a volume can move: ready on a worker, not moving, and named by
    // nothing that would follow its identifier, except the stopped sandbox
    // that moves with it.
    pub(crate) fn volume_movable(
        &self,
        volume: &Volume,
        mounted_by: Option<InstanceId>,
    ) -> Result<bool> {
        Ok(volume.state == State::Ready
            && volume.moving.is_none()
            && !volume.spare
            && volume.spec.runtime != Runtime::Docker
            && self.volume_unshared(volume, mounted_by)?)
    }

    // Whether nothing refers to a volume but the stopped sandbox that moves
    // with it, and that sandbox's service.
    pub(crate) fn volume_unshared(
        &self,
        volume: &Volume,
        mounted_by: Option<InstanceId>,
    ) -> Result<bool> {
        if let Some(id) = mounted_by {
            let instance = instances::find(&self.connection, id)?;
            if instance.desired == DesiredState::Running
                || !matches!(
                    instance.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                )
            {
                return Ok(false);
            }
        }
        Ok(!self.volume_wanted_elsewhere(volume, mounted_by)?)
    }

    // Whether anything refers to a volume but the sandbox that goes with it, and
    // that sandbox's service.
    pub(crate) fn volume_wanted_elsewhere(
        &self,
        volume: &Volume,
        mounted_by: Option<InstanceId>,
    ) -> Result<bool> {
        // A service's replica mounts the volume, and the service's revisions
        // name it.
        let service = mounted_by
            .map(|id| workloads::owner(&self.connection, id))
            .transpose()?
            .flatten()
            .map(|workload| workload.id);

        let references = self.volume_references(volume.id)?;
        for id in &references.instances {
            if Some(*id) == mounted_by {
                continue;
            }

            let instance = instances::find(&self.connection, *id)?;
            let ended = matches!(
                instance.observed,
                ObservedState::Stopped { .. }
                    | ObservedState::Failed { .. }
                    | ObservedState::Removed
            );
            if service.is_none()
                || !ended
                || workloads::owner(&self.connection, *id)?.map(|workload| workload.id) != service
            {
                return Ok(true);
            }
        }

        Ok(!references.runs.is_empty()
            || !self.list_volume_workspaces(volume.id)?.is_empty()
            || self
                .list_volume_workloads(volume.id)?
                .iter()
                .any(|workload| Some(*workload) != service))
    }

    // Starts a move: a new allocation on the target that imports this
    // volume's data takes over its name, and the old worker exports the data.
    pub fn move_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &MoveRequest,
        node: NodeId,
        mounted_by: Option<InstanceId>,
    ) -> Result<Volume> {
        let target = target.into();
        if let Some(volume) = receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Move {
                    volume,
                    target: original,
                } if target.to_string() == original => Some(volume),
                _ => None,
            },
        )? {
            return self.find_volume(volume);
        }

        let mut old = self.find_volume(&target)?;
        if old.worker == node {
            return Err(StoreError::conflict("the volume is already on that worker"));
        }

        if !self.volume_movable(&old, mounted_by)? {
            return Err(StoreError::conflict(
                "only a ready Firecracker volume on a worker that nothing references can move",
            ));
        }

        let tx = self.connection.write()?;
        placement::admit_node(&tx, node)?;
        records::ensure_capacity(&tx, RETAINED_ON_WORKER, [node], CAPACITY, || {
            StoreError::quota_exceeded(
                "worker volume catalogue is full, including retained removal records",
            )
        })?;
        let new = Volume {
            created_by: old.created_by.clone(),
            project: old.project,
            worker: node,
            source: Some(Source::Volume { id: old.id }),
            moving: None,
            move_error: None,
            owner: old.owner.clone(),
            spare: false,
            backup: None,
            backups: None,
            id: VolumeId::new(),
            attempt: AttemptId::new(),
            request_id: request.request_id,
            spec: old.spec.clone(),
            state: State::Creating,
        };
        old.moving = Some(Moving {
            to: new.id,
            export: Export::Requested,
            purpose: Purpose::Move,
        });
        old.move_error = None;
        update_volume(&tx, &old)?;
        insert_volume(&tx, &new)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Move {
                volume: new.id,
                target: target.to_string(),
            },
        )?;
        tx.commit()?;
        Ok(new)
    }

    // The worker that holds a moving volume finished uploading it.
    pub fn finish_volume_export(&mut self, id: VolumeId) -> Result<()> {
        let tx = self.connection.write()?;
        let mut volume = volumes::find(&tx, id)?;
        match &mut volume.moving {
            Some(moving) if moving.export == Export::Requested => {
                moving.export = Export::Ready;
            }
            Some(_) => return Ok(()),
            None => return Err(StoreError::conflict("the volume is not moving")),
        }

        update_volume(&tx, &volume)?;
        tx.commit()?;
        Ok(())
    }

    // The volume whose data a worker imports for the allocation it holds.
    pub fn volume_import(&self, source: VolumeId, node: NodeId) -> Result<Volume> {
        let old = self.find_volume(source)?;
        let to = old
            .moving
            .as_ref()
            .ok_or_else(|| StoreError::conflict("the volume is not moving"))?
            .to;
        if self.find_volume(to)?.worker != node {
            return Err(StoreError::conflict("the volume moves to another worker"));
        }
        Ok(old)
    }

    // Advances every move by what the workers reported: a ready import
    // deletes the old allocation, and a failed one is deleted and gives the
    // old one its name back. Returns the old allocations of finished moves.
    pub fn advance_volume_moves(&mut self) -> Result<Vec<Volume>> {
        // Every controller tick calls this; a write transaction replicates
        // through the group, so it opens one only while a volume moves.
        if records::list::<Volume>(&self.connection, MOVING, [])?.is_empty() {
            return Ok(Vec::new());
        }

        let tx = self.connection.write()?;
        let moving: Vec<Volume> = records::list(&tx, MOVING, [])?;
        let mut finished = Vec::new();
        for mut old in moving {
            let Some(target) = &old.moving else {
                continue;
            };
            let restore = match target.purpose {
                Purpose::Move => false,
                Purpose::Restore => true,
                // What becomes of a filled spare is up to whoever asked for it.
                Purpose::Spare => {
                    if volumes::find(&tx, target.to)?.state != State::Creating {
                        old.moving = None;
                        update_volume(&tx, &old)?;
                        finished.push(old);
                    }

                    continue;
                }
            };
            let mut new = volumes::find(&tx, target.to)?;
            match (&new.state, &old.state) {
                (State::Ready, State::Ready) => {
                    if restore {
                        remap_mounts(&tx, old.id, new.id)?;
                    }

                    reassign_backups(&tx, old.id, new.id)?;
                    old.state = State::Deleting;
                    update_volume(&tx, &old)?;
                }
                (State::Ready, State::Removed | State::Lost) => {
                    if restore {
                        remap_mounts(&tx, old.id, new.id)?;
                    }

                    reassign_backups(&tx, old.id, new.id)?;
                    old.state = State::Removed;
                    old.moving = None;
                    update_volume(&tx, &old)?;
                    finished.push(old);
                }
                (State::Failed { reason }, _) => {
                    old.move_error = Some(reason.clone());
                    new.state = State::Deleting;
                    update_volume(&tx, &new)?;
                    update_volume(&tx, &old)?;
                }
                (State::Removed, _) => {
                    old.moving = None;
                    update_volume(&tx, &old)?;
                    finished.push(old);
                }
                _ => {}
            }
        }

        tx.commit()?;
        Ok(finished)
    }
}
