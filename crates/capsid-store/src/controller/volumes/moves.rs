use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    Instance, NodeId, VolumeId,
    relocation::MoveRequest,
    time::UnixMillis,
    volume::{Export, Moving, Purpose, Source, State, Volume},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore,
        instances::update_instance,
        volumes::{
            self,
            backups::{self, reassign_backups},
            catalog::{NewVolume, Receipt, provision, replayed},
            references::movable,
            update_volume,
        },
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const LIST_MOVING: &str = "
    SELECT record FROM volumes
    WHERE json_extract(record, '$.moving') IS NOT NULL ORDER BY rowid";

const LIST_MOUNTING: &str = "
    SELECT record FROM instances
    WHERE EXISTS (
        SELECT 1 FROM json_each(record, '$.spec.mounts')
        WHERE json_extract(value, '$.volume') = ?1
    )";

// Points the instances that mount a restored volume's old allocation at the
// new one.
fn remap_mounts(
    connection: &Connection,
    old: VolumeId,
    new: VolumeId,
    now: UnixMillis,
) -> Result<()> {
    for mut instance in records::list::<Instance>(connection, LIST_MOUNTING, [old])? {
        for mount in &mut instance.spec.mounts {
            if mount.volume == old {
                mount.volume = new;
            }
        }

        update_instance(connection, &instance, now)?;
    }
    Ok(())
}

// Records the allocation that takes the place of `old`, which gives up its
// name first.
pub(crate) fn replace(
    connection: &Connection,
    old: &mut Volume,
    new: NewVolume,
    export: Export,
    purpose: Purpose,
    now: UnixMillis,
) -> Result<Volume> {
    old.moving = Some(Moving {
        to: new.id,
        export,
        purpose,
    });
    old.move_error = None;
    update_volume(connection, old, now)?;
    provision(connection, new, now)
}

fn moved(
    connection: &Connection,
    scope: Scope,
    target: &Target<VolumeId>,
    request: &MoveRequest,
) -> Result<Option<Volume>> {
    replayed(connection, scope, request.request_id, |old| match old {
        Receipt::Move {
            target: original,
            request: old,
            volume,
            new,
        } => (target.matches(&volume, &original) && old == *request).then_some(new),
        _ => None,
    })
}

impl ControllerStore {
    // What an earlier try of this move made, for a caller that would choose a
    // worker for it otherwise.
    pub fn replay_move_volume(
        &self,
        target: impl Into<Target<VolumeId>>,
        request: &MoveRequest,
    ) -> Result<Option<Volume>> {
        moved(&self.connection, self.scope, &target.into(), request)
    }

    // Starts a move: a new allocation on `node` that imports this volume's data
    // takes over its name, and the old worker exports the data.
    pub fn move_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &MoveRequest,
        node: NodeId,
        now: UnixMillis,
    ) -> Result<Volume> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(volume) = moved(&tx, self.scope, &target, request)? {
            return Ok(volume);
        }

        let mut old = named::find_named::<Volume>(&tx, self.scope, &target)?;
        if old.worker == node {
            return Err(StoreError::conflict("the volume is already on that worker"));
        }

        if !movable(&tx, &old, None)? {
            return Err(StoreError::conflict(
                "only a ready volume on a worker that nothing references can move, and not one of Docker's",
            ));
        }

        let source = Source::Volume { id: old.id };
        let new = NewVolume::replacing(&old, request.request_id, node, source);
        let new = replace(&tx, &mut old, new, Export::Requested, Purpose::Move, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Move {
                target: target.to_string(),
                request: request.clone(),
                volume: old.id,
                new: new.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(new)
    }

    // The worker that holds a moving volume finished uploading it.
    pub fn finish_volume_export(&mut self, id: VolumeId, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut volume = volumes::find(&tx, id)?;
        match &mut volume.moving {
            Some(moving) if moving.export == Export::Requested => {
                moving.export = Export::Ready;
            }
            Some(_) => return Ok(()),
            None => return Err(StoreError::conflict("the volume is not moving")),
        }

        update_volume(&tx, &volume, now)?;
        tx.commit()
    }

    // The volume whose data a worker imports for the allocation it holds.
    pub fn volume_import(&self, source: VolumeId, node: NodeId) -> Result<Volume> {
        let tx = self.connection.snapshot()?;
        let old = named::find_named::<Volume>(&tx, self.scope, source)?;
        let to = old
            .moving
            .as_ref()
            .ok_or_else(|| StoreError::conflict("the volume is not moving"))?
            .to;
        if volumes::find(&tx, to)?.worker != node {
            return Err(StoreError::conflict("the volume moves to another worker"));
        }
        Ok(old)
    }

    // Advances every move by what the workers reported: a ready import
    // deletes the old allocation, and a failed one is deleted and gives the
    // old one its name back. Returns the old allocations of finished moves.
    pub fn advance_volume_moves(&mut self, now: UnixMillis) -> Result<Vec<Volume>> {
        // Every controller tick calls this; a write transaction replicates
        // through the group, so it opens one only while a volume moves.
        if records::list::<Volume>(&self.connection, LIST_MOVING, [])?.is_empty() {
            return Ok(Vec::new());
        }

        let tx = self.connection.write()?;
        let moving: Vec<Volume> = records::list(&tx, LIST_MOVING, [])?;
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
                        update_volume(&tx, &old, now)?;
                        finished.push(old);
                    }

                    continue;
                }
            };
            let mut new = volumes::find(&tx, target.to)?;
            match (&new.state, &old.state) {
                (State::Ready, State::Ready | State::Removed | State::Lost) => {
                    if restore {
                        remap_mounts(&tx, old.id, new.id, now)?;
                    }

                    backups::abandon(&tx, &mut old, backups::VOLUME_GONE, now)?;
                    reassign_backups(&tx, old.id, new.id, now)?;
                    if old.state == State::Ready {
                        old.state = State::Deleting;
                        update_volume(&tx, &old, now)?;
                    } else {
                        old.state = State::Removed;
                        old.moving = None;
                        update_volume(&tx, &old, now)?;
                        finished.push(old);
                    }
                }
                (State::Failed { reason }, _) => {
                    old.move_error = Some(reason.clone());
                    new.state = State::Deleting;
                    update_volume(&tx, &new, now)?;
                    update_volume(&tx, &old, now)?;
                }
                (State::Removed, _) => {
                    old.moving = None;
                    update_volume(&tx, &old, now)?;
                    finished.push(old);
                }
                _ => {}
            }
        }

        tx.commit()?;
        Ok(finished)
    }
}
