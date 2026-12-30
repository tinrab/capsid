use std::{cmp::Reverse, collections::BTreeMap};

use capsid_core::{
    Category,
    units::{MIB, mib},
};
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    BackupId, DesiredState, InstanceId, NAME, NodeId, ProjectId, RequestId, Runtime, Valid,
    Validate, VolumeId,
    event::{Detail, Kind as EventKind},
    project::{Limit, Usage},
    time::UnixMillis,
    volume::{
        Export, Purpose, Source, State, Volume,
        backup::{self, Backup, Content, MAX_PER_VOLUME, Policy},
    },
};
use capsid_protocol::reason;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, checkpoints, events, instances, offsite,
        projects::quota,
        volumes::{
            self,
            catalog::{NewVolume, Receipt, admit_size, replayed},
            moves::replace,
            references::{VolumeReferences, references, service_of},
            update_volume,
        },
    },
    named,
    receipts::{self, RequestKind},
    scope::{Requester, Scope, in_scope},
};

const INSERT_BACKUP: &str = "
    INSERT INTO volume_backups (id, project, name, volume, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)";

// A backup holds the volume's ciphertext, so it names the volume's key, which
// the volume may not have before its first mount.
const SET_BACKUP_KEY: &str = "
    UPDATE volume_backups SET key = (SELECT key FROM volumes WHERE id = volume)
    WHERE id = ?1";

const UPDATE_BACKUP: &str =
    "UPDATE volume_backups SET volume = ?2, state = ?3, record = ?4 WHERE id = ?1";

const LIST_BACKUPS: &str = concat!(
    "SELECT record FROM volume_backups WHERE ",
    in_scope!("?1"),
    " ORDER BY rowid"
);

const LIST_NEWEST_BACKUPS: &str = "
    SELECT volume, MAX(json_extract(record, '$.taken_at')) FROM volume_backups
    WHERE state = 'ready' GROUP BY volume";

const LIST_VOLUME_BACKUPS: &str = "
    SELECT record FROM volume_backups WHERE volume = ?1 ORDER BY rowid";

const BACKUP_UNDER_WAY: &str =
    "SELECT EXISTS(SELECT 1 FROM volume_backups WHERE volume = ?1 AND state = 'creating')";

const COUNT_VOLUME_BACKUPS: &str = "SELECT COUNT(*) FROM volume_backups WHERE volume = ?1";

const DELETE_BACKUP: &str = "DELETE FROM volume_backups WHERE id = ?1";

const RESTORING_FROM_BACKUP: &str = "
    SELECT EXISTS(SELECT 1 FROM volumes WHERE state = 'creating'
        AND json_extract(record, '$.source.kind') = 'backup'
        AND json_extract(record, '$.source.id') = ?1)";

pub(crate) const VOLUME_GONE: &str =
    "the volume was replaced or removed before the backup was complete";

named::named!(Backup {
    id: BackupId,
    resource: Backup,
    table: "volume_backups"
});

impl events::Evented for Backup {
    const KIND: EventKind = EventKind::Backup;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    // A person follows the backups of a volume, and most have no name.
    fn name(&self) -> Option<String> {
        Some(self.volume_name.clone())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        match &after.state {
            backup::State::Failed { reason }
                if before.is_none_or(|before| before.state != after.state) =>
            {
                vec![Detail::Reason {
                    reason: reason.clone(),
                }]
            }
            _ => Vec::new(),
        }
    }
}

// Why a backup is taken.
enum Occasion<'a> {
    Requested(&'a backup::CreateRequest),
    Scheduled,
}

struct Pruned {
    // The scheduled backups that remain, newest first.
    kept: Vec<Backup>,

    pruned: bool,
}

pub(crate) fn find(connection: &Connection, id: BackupId) -> Result<Backup> {
    named::find_id::<Backup>(connection, &id)
}

// Where a volume that is filled from this backup gets its data.
pub(crate) fn source_of(backup: &Backup) -> Result<Source> {
    let content = backup
        .content
        .as_ref()
        .ok_or_else(|| StoreError::corrupt("a ready backup has no content"))?;
    Ok(Source::Backup {
        id: backup.id,
        manifest: content.manifest.clone(),
    })
}

fn ensure_ready(backup: &Backup) -> Result<()> {
    if backup.state != backup::State::Ready {
        return Err(StoreError::conflict("the backup is not ready"));
    }
    Ok(())
}

pub(crate) fn find_ready(connection: &Connection, scope: Scope, id: BackupId) -> Result<Backup> {
    let backup = named::find_named::<Backup>(connection, scope, id)?;
    ensure_ready(&backup)?;
    Ok(backup)
}

pub(crate) fn ensure_covered(runtime: Runtime) -> Result<()> {
    if runtime == Runtime::Docker {
        return Err(StoreError::invalid(
            "Docker manages its own volumes, so backups don't cover them",
        ));
    }
    Ok(())
}

pub(crate) fn update_backup(
    connection: &Connection,
    backup: &Backup,
    now: UnixMillis,
) -> Result<()> {
    let before = find(connection, backup.id)?;
    records::update(
        connection,
        UPDATE_BACKUP,
        params![
            backup.id,
            backup.volume,
            backup.state.kind().as_str(),
            records::encode(backup)?
        ],
        Resource::Backup,
        backup.id,
    )?;
    events::record(connection, Some(&before), backup, now)
}

pub(crate) fn fail_backup(
    connection: &Connection,
    backup: &mut Backup,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    backup.state = backup::State::Failed {
        reason: reason::truncate(reason),
    };
    update_backup(connection, backup, now)
}

// Fails the backup that `volume` waits for, which its worker won't finish. The
// caller writes the volume.
pub(crate) fn abandon(
    connection: &Connection,
    volume: &mut Volume,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    if let Some(pending) = volume.backup.take() {
        let mut pending = find(connection, pending)?;
        fail_backup(connection, &mut pending, reason, now)?;
    }
    Ok(())
}

// Has a volume's worker stop taking `backup`, and answers the volume.
fn release(connection: &Connection, backup: &Backup, now: UnixMillis) -> Result<Volume> {
    let mut volume = volumes::find(connection, backup.volume)?;
    if volume.backup == Some(backup.id) {
        volume.backup = None;
        update_volume(connection, &volume, now)?;
    }
    Ok(volume)
}

// Drops a backup's record; each controller then discards its copy.
fn delete_backup(connection: &Connection, backup: &Backup, now: UnixMillis) -> Result<()> {
    records::execute(connection, DELETE_BACKUP, [backup.id])?;
    release(connection, backup, now)?;
    events::removed(connection, backup, now)
}

fn insert_backup(
    connection: &Connection,
    by: &Requester,
    volume: &mut Volume,
    occasion: Occasion<'_>,
    now: UnixMillis,
) -> Result<Backup> {
    if volume.state != State::Ready || volume.moving.is_some() {
        return Err(StoreError::conflict(
            "only a ready volume that is not moving can be backed up",
        ));
    }

    ensure_covered(volume.spec.runtime)?;
    if records::exists(connection, BACKUP_UNDER_WAY, [volume.id])? {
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

    // What it takes is only known once it is complete.
    admit(connection, by, volume.project, 1)?;
    let backup = put_backup(
        connection,
        by,
        volume,
        occasion,
        backup::State::Creating,
        now,
    )?;
    // The worker learns of the backup through its volume catalogue.
    volume.backup = Some(backup.id);
    update_volume(connection, volume, now)?;
    Ok(backup)
}

fn admit(
    connection: &Connection,
    by: &Requester,
    project: ProjectId,
    written_mib: u64,
) -> Result<()> {
    let usage = Usage::from([(Limit::SnapshotMib, written_mib)]);
    quota::admit(connection, by.home, project, &usage)
}

fn put_backup(
    connection: &Connection,
    by: &Requester,
    volume: &Volume,
    occasion: Occasion<'_>,
    state: backup::State,
    now: UnixMillis,
) -> Result<Backup> {
    let (request_id, name, scheduled) = match occasion {
        Occasion::Requested(request) => (request.request_id, request.name.clone(), false),
        Occasion::Scheduled => (RequestId::new(), None, true),
    };
    let backup = Backup {
        created_by: by.actor.clone(),
        id: BackupId::new(),
        project: volume.project,
        request_id,
        name,
        volume: volume.id,
        volume_name: volume.spec.name.to_string(),
        worker: volume.worker,
        spec: volume.spec.clone(),
        scheduled,
        requested_at: now,
        taken_at: None,
        content: None,
        state,
    };
    records::execute(
        connection,
        INSERT_BACKUP,
        params![
            backup.id,
            backup.project,
            backup.name,
            backup.volume,
            backup.state.kind().as_str(),
            records::encode(&backup)?
        ],
    )?;
    events::record(connection, None, &backup, now)?;
    Ok(backup)
}

impl ControllerStore {
    pub fn find_backup(&self, target: impl Into<Target<BackupId>>) -> Result<Backup> {
        named::find_named::<Backup>(&self.connection, self.scope, target)
    }

    pub fn list_backups(&self, volume: Option<VolumeId>) -> Result<Vec<Backup>> {
        let tx = self.connection.snapshot()?;
        match volume {
            Some(volume) => records::list(&tx, LIST_VOLUME_BACKUPS, [volume]),
            None => records::list(&tx, LIST_BACKUPS, [self.scope.glob()]),
        }
    }

    pub fn create_backup(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &backup::CreateRequest,
        now: UnixMillis,
    ) -> Result<Backup> {
        let target = target.into();
        let by = self.requester();
        let tx = self.connection.write()?;
        if let Some(backup) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            |old: Receipt| match old {
                Receipt::Backup {
                    target: original,
                    request: old,
                    volume,
                    backup,
                } => (target.matches(&volume, &original) && old == *request).then_some(backup),
                _ => None,
            },
        )? {
            return find(&tx, backup);
        }

        let mut volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        if let Some(name) = &request.name {
            NAME.validate(name)?;
            named::ensure_free::<Backup>(&tx, volume.project, name)?;
        }

        let backup = insert_backup(&tx, &by, &mut volume, Occasion::Requested(request), now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Backup {
                target: target.to_string(),
                request: request.clone(),
                volume: volume.id,
                backup: backup.id,
            },
            now,
        )?;
        tx.commit()?;
        Ok(backup)
    }

    pub fn remove_backup(
        &mut self,
        target: impl Into<Target<BackupId>>,
        request: RequestId,
        now: UnixMillis,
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
                    target: original,
                    backup,
                } => target.matches(&backup.id, &original).then_some(backup),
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

        delete_backup(&tx, &backup, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request,
            &Receipt::RemoveBackup {
                target: target.to_string(),
                backup: Box::new(backup.clone()),
            },
            now,
        )?;
        tx.commit()?;
        Ok(backup)
    }

    // All of a backup reached the controllers.
    pub fn finish_backup(&mut self, id: BackupId, content: Content, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut backup = find(&tx, id)?;
        if backup.state != backup::State::Creating {
            return Ok(());
        }

        // The volume may have grown since the backup was asked for.
        let size_mib = volumes::find(&tx, backup.volume)?.spec.size_mib;
        if content.bytes == 0 || !content.bytes.is_multiple_of(MIB) || content.bytes > mib(size_mib)
        {
            return Err(StoreError::invalid(
                "the backup has another length than its volume",
            ));
        }

        let written_mib = content.written_bytes.div_ceil(MIB);
        match admit(&tx, &Requester::controller(), backup.project, written_mib) {
            Err(error) if error.category() == Category::QuotaExceeded => {
                fail_backup(&tx, &mut backup, &reason::of(&error), now)?;
                release(&tx, &backup, now)?;
                return tx.commit();
            }
            admitted => admitted?,
        }

        // A volume that grows is as long as its worker has made it so far.
        backup.spec.size_mib = content.bytes / MIB;
        backup.content = Some(content);
        backup.state = backup::State::Ready;
        backup.taken_at = Some(now);
        records::execute(&tx, SET_BACKUP_KEY, [backup.id])?;
        update_backup(&tx, &backup, now)?;
        let volume = release(&tx, &backup, now)?;
        if backup.scheduled
            && let Some(policy) = offsite::volume_policy(&tx, &volume)?
        {
            prune(&tx, volume.id, &policy, now)?;
        }

        tx.commit()
    }

    pub fn fail_backup(&mut self, id: BackupId, reason: &str, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut backup = find(&tx, id)?;
        if backup.state != backup::State::Creating {
            return Ok(());
        }

        fail_backup(&tx, &mut backup, reason, now)?;
        release(&tx, &backup, now)?;
        tx.commit()
    }

    pub fn set_backup_policy(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        policy: Option<Valid<Policy>>,
        now: UnixMillis,
    ) -> Result<Volume> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut volume = named::find_named::<Volume>(&tx, self.scope, &target)?;
        ensure_covered(volume.spec.runtime)?;
        volume.backups = policy.map(Valid::into_inner);
        update_volume(&tx, &volume, now)?;
        tx.commit()?;
        Ok(volume)
    }

    // Takes the backups whose slots came and removes scheduled ones past
    // what their volume keeps. Returns the backups it started.
    pub fn schedule_backups(&mut self, now: UnixMillis) -> Result<Vec<Backup>> {
        // Every controller tick calls this; it opens a write transaction only
        // when a volume has a schedule.
        if offsite::scheduled_volumes(&self.connection)?.is_empty() {
            return Ok(Vec::new());
        }

        let tx = self.connection.write()?;
        let mut started = Vec::new();
        let mut changed = false;
        for (mut volume, policy) in offsite::scheduled_volumes(&tx)? {
            let scheduled = prune(&tx, volume.id, &policy, now)?;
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
                Occasion::Scheduled,
                now,
            ) {
                Ok(backup) => {
                    started.push(backup);
                    changed = true;
                }
                // The project is at its limit, or suspended. It is tried again when
                // the next one is due.
                Err(error)
                    if matches!(
                        error.category(),
                        Category::QuotaExceeded | Category::Conflict
                    ) =>
                {
                    let failed = backup::State::Failed {
                        reason: reason::of(&error),
                    };
                    let by = Requester::controller();
                    put_backup(&tx, &by, &volume, Occasion::Scheduled, failed, now)?;
                    changed = true;
                }
                // A manual backup in progress waits for the next tick.
                Err(error) if error.is_temporary_refusal() => {}
                Err(error) => return Err(error),
            }
        }

        if changed {
            tx.commit()?;
        }
        Ok(started)
    }

    // The newest backup of a volume, of those for which `prefer` holds if there
    // are any.
    pub fn newest_backup(
        &self,
        volume: VolumeId,
        prefer: impl Fn(&Backup) -> bool,
    ) -> Result<Option<Backup>> {
        Ok(self
            .list_backups(Some(volume))?
            .into_iter()
            .filter(|backup| backup.state == backup::State::Ready)
            .max_by_key(|backup| (prefer(backup), backup.taken_at)))
    }

    // The backup that a worker's new volume imports.
    pub fn backup_import(&self, volume: VolumeId, node: NodeId) -> Result<Backup> {
        let tx = self.connection.snapshot()?;
        let volume = named::find_named::<Volume>(&tx, self.scope, volume)?;
        if volume.worker != node || volume.state != State::Creating {
            return Err(StoreError::denied(
                "the volume is not being created on this worker",
            ));
        }

        let Some(Source::Backup { id, .. }) = volume.source else {
            return Err(StoreError::conflict(
                "the volume is not filled from a backup",
            ));
        };
        find_ready(&tx, self.scope, id)
    }

    // What an earlier try of this restore made, for a caller that would choose
    // a worker for it otherwise.
    pub fn replay_restore_volume(
        &self,
        target: impl Into<Target<VolumeId>>,
        request: &backup::RestoreRequest,
    ) -> Result<Option<Volume>> {
        restored(&self.connection, self.scope, &target.into(), request)
    }

    // Replaces a volume with one filled from a backup, on `node`. The new
    // volume takes the name at once, and the instances that mount the old one,
    // which must be stopped, mount the new one once it is ready.
    pub fn restore_volume(
        &mut self,
        target: impl Into<Target<VolumeId>>,
        request: &backup::RestoreRequest,
        node: NodeId,
        mounted_by: Option<InstanceId>,
        now: UnixMillis,
    ) -> Result<Volume> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(volume) = restored(&tx, self.scope, &target, request)? {
            return Ok(volume);
        }

        let mut old = named::find_named::<Volume>(&tx, self.scope, &target)?;
        let backup = named::find_named::<Backup>(&tx, self.scope, request.backup.as_str())?;
        ensure_restorable(&old, &backup)?;
        let references = references(&tx, old.id)?;
        ensure_unused(&tx, &references, mounted_by)?;
        for instance in &references.instances {
            if old.state == State::Lost {
                checkpoints::forget_in_place(&tx, *instance)?;
            } else {
                checkpoints::discard_in_place(&tx, *instance)?;
            }
        }

        let source = source_of(&backup)?;
        let mut new = NewVolume::replacing(&old, request.request_id, node, source);
        new.spec.uid = backup.spec.uid;
        new.spec.gid = backup.spec.gid;
        new.spec.size_mib = request.restored_mib(&old.spec, &backup.spec);
        new.spec.validate()?;
        let added = new.spec.size_mib - old.spec.size_mib;
        admit_size(&tx, self.home, old.project, added)?;
        let new = replace(&tx, &mut old, new, Export::Ready, Purpose::Restore, now)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Volume,
            request.request_id,
            &Receipt::Restore {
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
}

fn restored(
    connection: &Connection,
    scope: Scope,
    target: &Target<VolumeId>,
    request: &backup::RestoreRequest,
) -> Result<Option<Volume>> {
    replayed(connection, scope, request.request_id, |old| match old {
        Receipt::Restore {
            target: original,
            request: old,
            volume,
            new,
        } => (target.matches(&volume, &original) && old == *request).then_some(new),
        _ => None,
    })
}

// Only stopped instances may mount a volume being restored, and nothing else
// may refer to it but the service that moves with it, which points its
// revisions at the new allocation itself (`remap_mounts`).
fn ensure_unused(
    connection: &Connection,
    references: &VolumeReferences,
    mounted_by: Option<InstanceId>,
) -> Result<()> {
    for id in &references.instances {
        let instance = instances::find(connection, *id)?;
        let stopped = instance.desired != DesiredState::Running && instance.observed.ended();
        if !stopped && Some(instance.id) != mounted_by {
            return Err(StoreError::conflict(
                "stop the instances that mount the volume before restoring it",
            ));
        }
    }

    if references.beyond_instances(service_of(connection, mounted_by)?) {
        return Err(StoreError::conflict(
            "the volume is referenced by a pending run, a workspace, or a workload",
        ));
    }
    Ok(())
}

fn ensure_restorable(old: &Volume, backup: &Backup) -> Result<()> {
    ensure_ready(backup)?;
    if !matches!(old.state, State::Ready | State::Lost) || old.moving.is_some() {
        return Err(StoreError::conflict(
            "only a ready or lost volume that is not moving can be restored",
        ));
    }

    if backup.spec.filesystem != old.spec.filesystem || backup.spec.runtime != old.spec.runtime {
        return Err(StoreError::invalid(
            "the backup's filesystem or runtime differs from the volume's",
        ));
    }
    Ok(())
}

// When the newest ready backup of each volume was taken.
pub(crate) fn newest(connection: &Connection) -> Result<BTreeMap<VolumeId, UnixMillis>> {
    let taken = records::rows(connection, LIST_NEWEST_BACKUPS, [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    Ok(taken.into_iter().collect())
}

// Removes the scheduled backups of a volume past what its policy keeps,
// oldest first, and every failed one but the newest.
fn prune(
    connection: &Connection,
    volume: VolumeId,
    policy: &Policy,
    now: UnixMillis,
) -> Result<Pruned> {
    let mut scheduled: Vec<Backup> =
        records::list::<Backup>(connection, LIST_VOLUME_BACKUPS, [volume])?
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
            delete_backup(connection, &backup, now)?;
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
    now: UnixMillis,
) -> Result<()> {
    for mut backup in records::list::<Backup>(connection, LIST_VOLUME_BACKUPS, [old])? {
        backup.volume = new;
        update_backup(connection, &backup, now)?;
    }
    Ok(())
}

fn restoring(connection: &Connection, backup: BackupId) -> Result<bool> {
    records::exists(connection, RESTORING_FROM_BACKUP, [backup])
}
