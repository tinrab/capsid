use std::cmp::Reverse;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    BackupId, DesiredState, InstanceId, NodeId, ObservedState, RequestId, Runtime, Valid, VolumeId,
    project::Usage,
    time::UnixMillis,
    volume::{
        Export, Moving, Owner, Source, State, Volume,
        backup::{self, Backup, MAX_PER_VOLUME, Policy},
    },
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, checkpoints, instances,
        projects::quota,
        volumes::{
            self, VolumeReferences,
            catalog::{Receipt, created, insert_created, insert_new},
            update_volume,
        },
        workloads,
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Requester, in_scope},
};

const INSERT_BACKUP: &str = "
    INSERT INTO volume_backups (id, name, volume, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4, json_extract(?4, '$.project'))";

const UPDATE_BACKUP: &str =
    "UPDATE volume_backups SET state = json_extract(?2, '$.state.kind'), record = ?2 WHERE id = ?1";

const BACKUPS: &str = concat!(
    "
    SELECT record FROM volume_backups
    WHERE ",
    in_scope!("?1"),
    "
    ORDER BY rowid"
);

const VOLUME_BACKUPS: &str = "SELECT record FROM volume_backups WHERE volume = ?1 ORDER BY rowid";

const VOLUME_BACKUP_CREATING: &str =
    "SELECT EXISTS(SELECT 1 FROM volume_backups WHERE volume = ?1 AND state = 'creating')";

const COUNT_VOLUME_BACKUPS: &str = "SELECT COUNT(*) FROM volume_backups WHERE volume = ?1";

const CREATING_LOCAL: &str = "
    SELECT record FROM volume_backups
    WHERE state = 'creating' AND json_extract(record, '$.worker') IS NULL ORDER BY rowid";

const SCHEDULED_VOLUMES: &str = "
    SELECT record FROM volumes
    WHERE json_extract(record, '$.backups') IS NOT NULL AND state = 'ready' ORDER BY rowid";

const DELETE_VOLUME_BACKUP: &str = "DELETE FROM volume_backups WHERE id = ?1";

const VOLUME_BACKUP_NAME_TAKEN: &str =
    "SELECT EXISTS(SELECT 1 FROM volume_backups WHERE name = ?1 AND project = ?2)";

const RESTORING_FROM_BACKUP: &str = "
    SELECT EXISTS(SELECT 1 FROM volumes WHERE state = 'creating'
        AND json_extract(record, '$.source.kind') = 'backup'
        AND json_extract(record, '$.source.id') = ?1)";

const UPDATE_VOLUME_BACKUP_VOLUME: &str =
    "UPDATE volume_backups SET volume = ?2, record = ?3 WHERE id = ?1";

impl Named for Backup {
    type Id = BackupId;

    const RESOURCE: Resource = Resource::Backup;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM volume_backups
        WHERE id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM volume_backups
        WHERE name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

fn find(connection: &Connection, id: BackupId) -> Result<Backup> {
    named::find_id::<Backup>(connection, &id)
}

fn update_backup(connection: &Connection, backup: &Backup) -> Result<()> {
    records::update(
        connection,
        UPDATE_BACKUP,
        params![backup.id, records::encode(backup)?],
        Resource::Backup,
        backup.id,
    )
}

// Drops a backup's record; each controller then discards its copy.
fn delete_backup(connection: &Connection, backup: &Backup) -> Result<()> {
    records::execute(connection, DELETE_VOLUME_BACKUP, [backup.id])?;
    let mut volume = volumes::find(connection, backup.volume)?;
    if volume.backup == Some(backup.id) {
        volume.backup = None;
        update_volume(connection, &volume)?;
    }
    Ok(())
}

fn insert_backup(
    connection: &Connection,
    by: &Requester,
    volume: &mut Volume,
    request: RequestId,
    name: Option<String>,
    scheduled: bool,
    now: UnixMillis,
) -> Result<Backup> {
    if volume.state != State::Ready || volume.moving.is_some() {
        return Err(StoreError::conflict(
            "only a ready volume that is not moving can be backed up",
        ));
    }

    if volume.spec.runtime == Runtime::Docker {
        return Err(StoreError::invalid(
            "backups cover Firecracker volumes; Docker manages its own volumes",
        ));
    }

    if records::exists(connection, VOLUME_BACKUP_CREATING, [volume.id])? {
        return Err(StoreError::busy("a backup of this volume is in progress"));
    }

    records::ensure_capacity(
        connection,
        COUNT_VOLUME_BACKUPS,
        [volume.id],
        MAX_PER_VOLUME,
        || {
            StoreError::quota_exceeded(format!(
                "a volume keeps at most {MAX_PER_VOLUME} backups; remove old ones first"
            ))
        },
    )?;

    quota::admit(
        connection,
        by.home,
        volume.project,
        &Usage {
            snapshot_mib: volume.spec.size_mib,
            ..Usage::default()
        },
    )?;

    if let Some(name) = &name {
        capsid_model::NAME.validate(name)?;
        if records::exists(
            connection,
            VOLUME_BACKUP_NAME_TAKEN,
            params![name, volume.project],
        )? {
            return Err(StoreError::conflict("backup name is already in use"));
        }
    }

    let backup = Backup {
        created_by: by.actor.clone(),
        id: BackupId::new(),
        project: volume.project,
        request_id: request,
        name,
        volume: volume.id,
        volume_name: volume.spec.name.to_string(),
        worker: volume.worker,
        spec: volume.spec.clone(),
        scheduled,
        requested_at: now,
        taken_at: None,
        state: backup::State::Creating,
    };
    records::execute(
        connection,
        INSERT_BACKUP,
        params![
            backup.id,
            backup.name,
            backup.volume,
            records::encode(&backup)?
        ],
    )?;
    // A worker learns of the backup through its volume catalogue; the
    // controller takes backups of its own volumes itself.
    if volume.worker.is_some() {
        volume.backup = Some(backup.id);
        update_volume(connection, volume)?;
    }
    Ok(backup)
}

impl ControllerStore {
    pub fn find_backup(&self, target: impl Into<Target<BackupId>>) -> Result<Backup> {
        named::find_named::<Backup>(&self.connection, self.scope, target)
    }

    pub fn list_backups(&self, volume: Option<VolumeId>) -> Result<Vec<Backup>> {
        let tx = self.connection.snapshot()?;
        match volume {
            Some(volume) => records::list(&tx, VOLUME_BACKUPS, [volume]),
            None => records::list(&tx, BACKUPS, [self.scope.glob()]),
        }
    }

    pub fn create_backup(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &backup::CreateRequest,
        now: UnixMillis,
    ) -> Result<Backup> {
        let target = target.into();
        if let Some(backup) = receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Backup {
                    backup,
                    target: original,
                } if target.to_string() == original => Some(backup),
                _ => None,
            },
        )? {
            return self.find_backup(backup);
        }

        let by = self.requester();
        let tx = self.connection.write()?;
        let mut volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        let backup = insert_backup(
            &tx,
            &by,
            &mut volume,
            request.request_id,
            request.name.clone(),
            false,
            now,
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Backup {
                backup: backup.id,
                target: target.to_string(),
            },
        )?;
        tx.commit()?;
        Ok(backup)
    }

    pub fn remove_backup(
        &mut self,
        target: impl Into<Target<BackupId>>,
        request: RequestId,
    ) -> Result<Backup> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(backup) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            |old: Receipt| match old {
                Receipt::RemoveBackup {
                    backup,
                    target: original,
                } if target.to_string() == original => Some(backup),
                _ => None,
            },
        )? {
            return Ok(*backup);
        }

        let backup = named::find_named::<Backup>(&tx, self.scope, &target)?;
        if restoring(&tx, backup.id)? {
            return Err(StoreError::busy(
                "a volume is being filled from this backup",
            ));
        }

        delete_backup(&tx, &backup)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            &Receipt::RemoveBackup {
                backup: Box::new(backup.clone()),
                target: target.to_string(),
            },
        )?;
        tx.commit()?;
        Ok(backup)
    }

    // The copy of a backup reached the controllers.
    pub fn finish_backup(&mut self, id: BackupId, taken_at: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut backup = find(&tx, id)?;
        if backup.state != backup::State::Creating {
            return Ok(());
        }

        backup.state = backup::State::Ready;
        backup.taken_at = Some(taken_at);
        update_backup(&tx, &backup)?;
        let mut volume = volumes::find(&tx, backup.volume)?;
        if volume.backup == Some(id) {
            volume.backup = None;
            update_volume(&tx, &volume)?;
        }

        if backup.scheduled
            && let Some(policy) = &volume.backups
        {
            prune(&tx, volume.id, policy)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn fail_backup(&mut self, id: BackupId, reason: &str) -> Result<()> {
        let tx = self.connection.write()?;
        let mut backup = find(&tx, id)?;
        if backup.state != backup::State::Creating {
            return Ok(());
        }

        backup.state = backup::State::Failed {
            reason: capsid_protocol::reason::truncate(reason),
        };
        update_backup(&tx, &backup)?;
        let mut volume = volumes::find(&tx, backup.volume)?;
        if volume.backup == Some(id) {
            volume.backup = None;
            update_volume(&tx, &volume)?;
        }

        tx.commit()?;
        Ok(())
    }

    // Backups of the controller's own volumes, which it takes itself.
    pub fn list_local_backups(&self) -> Result<Vec<Backup>> {
        records::list(&self.connection, CREATING_LOCAL, [])
    }

    pub fn set_backup_policy(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        policy: Option<Valid<Policy>>,
    ) -> Result<Volume> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        if volume.spec.runtime == Runtime::Docker {
            return Err(StoreError::invalid(
                "backups cover Firecracker volumes; Docker manages its own volumes",
            ));
        }

        volume.backups = policy.map(Valid::into_inner);
        update_volume(&tx, &volume)?;
        tx.commit()?;
        Ok(volume)
    }

    // Takes the backups whose slots came and removes scheduled ones past
    // what their volume keeps. Returns the backups it started.
    pub fn schedule_backups(&mut self, now: UnixMillis) -> Result<Vec<Backup>> {
        // Every controller tick calls this; it opens a write transaction only
        // when a volume has a schedule.
        if records::list::<Volume>(&self.connection, SCHEDULED_VOLUMES, [])?.is_empty() {
            return Ok(Vec::new());
        }

        let tx = self.connection.write()?;
        let mut started = Vec::new();
        let mut changed = false;
        for mut volume in records::list::<Volume>(&tx, SCHEDULED_VOLUMES, [])? {
            let Some(policy) = volume.backups.clone() else {
                continue;
            };
            let scheduled = prune(&tx, volume.id, &policy)?;
            changed |= scheduled.pruned;
            let scheduled = scheduled.kept;
            let last = scheduled
                .first()
                .map_or(UnixMillis::from_ms(0), |backup| backup.requested_at);
            let Ok(schedule) = policy.schedule() else {
                continue;
            };
            if schedule.due(last, now).is_none() {
                continue;
            }

            match insert_backup(
                &tx,
                &Requester::controller(),
                &mut volume,
                RequestId::new(),
                None,
                true,
                now,
            ) {
                Ok(backup) => {
                    started.push(backup);
                    changed = true;
                }
                // A manual backup in progress or a full list waits for the
                // next tick.
                Err(error) if error.is_temporary_refusal() => {}
                Err(error) => return Err(error),
            }
        }

        if changed {
            tx.commit()?;
        }
        Ok(started)
    }

    pub fn newest_backup(&self, volume: VolumeId) -> Result<Option<Backup>> {
        Ok(self
            .list_backups(Some(volume))?
            .into_iter()
            .filter(|backup| backup.state == backup::State::Ready)
            .max_by_key(|backup| backup.taken_at))
    }

    // The backup that a worker's new volume imports.
    pub fn backup_import(&self, volume: VolumeId, node: NodeId) -> Result<Backup> {
        let volume = self.find_volume(volume)?;
        if volume.worker != Some(node) || volume.state != State::Creating {
            return Err(StoreError::denied(
                "the volume is not being created on this worker",
            ));
        }

        let Some(Source::Backup { id }) = volume.source else {
            return Err(StoreError::conflict(
                "the volume is not filled from a backup",
            ));
        };
        let backup = self.find_backup(id)?;
        if backup.state != backup::State::Ready {
            return Err(StoreError::conflict("the backup is not ready"));
        }
        Ok(backup)
    }

    pub fn create_volume_with(
        &mut self,
        request: RequestId,
        spec: Valid<capsid_model::volume::Spec>,
        worker: Option<NodeId>,
        backup: Option<BackupId>,
        policy: Option<Valid<Policy>>,
    ) -> Result<Volume> {
        self.create_owned_volume(request, spec, worker, backup, policy, None)
    }

    pub(crate) fn create_owned_volume(
        &mut self,
        request: RequestId,
        spec: Valid<capsid_model::volume::Spec>,
        worker: Option<NodeId>,
        backup: Option<BackupId>,
        policy: Option<Valid<Policy>>,
        owner: Option<Owner>,
    ) -> Result<Volume> {
        let project = self.project();
        let spec = spec.into_inner();
        let tx = self.connection.write()?;
        if let Some(volume) = created(&tx, self.scope, request, &spec, worker)? {
            return Ok(volume);
        }

        if let Some(backup) = backup {
            let backup = named::find_named::<Backup>(&tx, self.scope, backup)?;
            if backup.state != backup::State::Ready {
                return Err(StoreError::conflict("the backup is not ready"));
            }
        }

        quota::admit(
            &tx,
            self.home,
            project,
            &Usage {
                disk_mib: spec.size_mib,
                ..Usage::default()
            },
        )?;
        let mut volume = insert_new(
            &tx,
            project,
            request,
            spec,
            worker,
            backup.map(|id| Source::Backup { id }),
            self.actor.clone(),
        )?;
        insert_created(&tx, &volume)?;
        volume.backups = policy.map(Valid::into_inner);
        volume.owner = owner;
        update_volume(&tx, &volume)?;

        tx.commit()?;
        Ok(volume)
    }

    // Replaces a volume with one filled from a backup, on the same worker or
    // on node. The new volume takes the name once it is ready, and the
    // instances that mount the old one, which must be stopped, mount the new
    // one.
    pub fn replay_restore_volume(
        &self,
        target: impl Into<Target<VolumeId>>,
        request: RequestId,
    ) -> Result<Option<Volume>> {
        let target = target.into();
        receipts::replay(
            &self.connection,
            self.scope,
            RequestKind::Volume,
            request,
            |old: Receipt| match old {
                Receipt::Restore {
                    volume,
                    target: original,
                } if target.to_string() == original => Some(volume),
                _ => None,
            },
        )?
        .map(|volume| self.find_volume(volume))
        .transpose()
    }

    pub fn restore_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &backup::RestoreRequest,
        node: Option<NodeId>,
        mounted_by: Option<InstanceId>,
    ) -> Result<Volume> {
        let target = target.into();
        if let Some(volume) = self.replay_restore_volume(&target, request.request_id)? {
            return Ok(volume);
        }

        let old = self.find_volume(&target)?;
        let backup = self.find_backup(request.backup.as_str())?;
        restorable(&old, &backup)?;
        let references = self.volume_references(old.id)?;
        self.check_restore_references(&old, &references, mounted_by)?;

        let tx = self.connection.write()?;
        let new = restore_from(
            &tx,
            old,
            &backup,
            request.request_id,
            node,
            &references.instances,
        )?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Restore {
                volume: new.id,
                target: target.to_string(),
            },
        )?;
        tx.commit()?;
        Ok(new)
    }

    // Only stopped instances may mount a volume being restored, and nothing
    // else may refer to it but the service that moves with it.
    fn check_restore_references(
        &self,
        old: &Volume,
        references: &VolumeReferences,
        mounted_by: Option<InstanceId>,
    ) -> Result<()> {
        for instance in &references.instances {
            let instance = instances::find(&self.connection, *instance)?;
            let stopped = instance.desired != DesiredState::Running
                && matches!(
                    instance.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                );
            if !stopped && Some(instance.id) != mounted_by {
                return Err(StoreError::conflict(
                    "stop the instances that mount the volume before restoring it",
                ));
            }
        }

        // A service that moves with its restored volume points its revision
        // at the new allocation itself (`remap_service`).
        let service = match mounted_by {
            Some(id) => workloads::owner(&self.connection, id)?.map(|workload| workload.id),
            None => None,
        };
        if !references.runs.is_empty()
            || !self.list_volume_workspaces(old.id)?.is_empty()
            || self
                .list_volume_workloads(old.id)?
                .iter()
                .any(|workload| Some(*workload) != service)
        {
            return Err(StoreError::conflict(
                "the volume is referenced by a pending run, a workspace, or a workload",
            ));
        }
        Ok(())
    }
}

fn restorable(old: &Volume, backup: &Backup) -> Result<()> {
    if backup.state != backup::State::Ready {
        return Err(StoreError::conflict("the backup is not ready"));
    }

    if !matches!(old.state, State::Ready | State::Lost) || old.moving.is_some() {
        return Err(StoreError::conflict(
            "only a ready or lost volume that is not moving can be restored",
        ));
    }

    if backup.spec.size_mib != old.spec.size_mib
        || backup.spec.filesystem != old.spec.filesystem
        || backup.spec.runtime != old.spec.runtime
    {
        return Err(StoreError::invalid(
            "the backup's size, filesystem, or runtime differs from the volume's",
        ));
    }
    Ok(())
}

// Inserts the allocation that a restore fills from `backup` and points the
// old one at it.
fn restore_from(
    tx: &Connection,
    mut old: Volume,
    backup: &Backup,
    request: RequestId,
    worker: Option<NodeId>,
    mounting: &[InstanceId],
) -> Result<Volume> {
    // The old allocation gives up its name first, as in a move.
    old.moving = Some(Moving {
        to: VolumeId::new(),
        export: Export::Ready,
        restore: true,
    });
    old.move_error = None;
    update_volume(tx, &old)?;
    for instance in mounting {
        checkpoints::discard_in_place(tx, *instance, old.state == State::Lost)?;
    }

    let mut spec = backup.spec.clone();
    spec.name = old.spec.name.clone();
    let mut new = insert_new(
        tx,
        old.project,
        request,
        spec,
        worker,
        Some(Source::Backup { id: backup.id }),
        old.created_by.clone(),
    )?;
    new.backups = old.backups.clone();
    new.owner = old.owner.clone();
    update_volume(tx, &new)?;
    old.moving = Some(Moving {
        to: new.id,
        export: Export::Ready,
        restore: true,
    });
    update_volume(tx, &old)?;
    Ok(new)
}

struct Pruned {
    // The scheduled backups that remain, newest first.
    kept: Vec<Backup>,

    pruned: bool,
}

// Removes the scheduled backups of a volume past what its policy keeps,
// oldest first, and every failed one but the newest.
fn prune(connection: &Connection, volume: VolumeId, policy: &Policy) -> Result<Pruned> {
    let mut scheduled: Vec<Backup> = records::list::<Backup>(connection, VOLUME_BACKUPS, [volume])?
        .into_iter()
        .filter(|backup| backup.scheduled)
        .collect();
    scheduled.sort_by_key(|backup| Reverse(backup.requested_at));

    let mut ready = 0;
    let mut failed = 0;
    let mut kept = Vec::new();
    let mut pruned = false;
    for backup in scheduled {
        let stale = match backup.state {
            backup::State::Creating => false,
            backup::State::Ready => {
                ready += 1;
                ready > usize::from(policy.keep)
            }
            // The newest failure stays so that inspection shows it.
            backup::State::Failed { .. } => {
                failed += 1;
                failed > 1
            }
        };
        if stale && !restoring(connection, backup.id)? {
            delete_backup(connection, &backup)?;
            pruned = true;
        } else {
            kept.push(backup);
        }
    }
    Ok(Pruned { kept, pruned })
}

// A volume's backups follow its name to the allocation that replaces it in a
// move or a restore.
pub(crate) fn reassign_backups(
    connection: &Connection,
    old: VolumeId,
    new: VolumeId,
) -> Result<()> {
    for mut backup in records::list::<Backup>(connection, VOLUME_BACKUPS, [old])? {
        backup.volume = new;
        records::execute(
            connection,
            UPDATE_VOLUME_BACKUP_VOLUME,
            params![backup.id, new, records::encode(&backup)?],
        )?;
    }
    Ok(())
}

fn restoring(connection: &Connection, backup: BackupId) -> Result<bool> {
    records::exists(connection, RESTORING_FROM_BACKUP, [backup])
}
