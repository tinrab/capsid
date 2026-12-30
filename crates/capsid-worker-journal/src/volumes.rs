use std::collections::HashSet;

use capsid_database::{Resource, Result, StoreError, records, sql::Transactions};
use capsid_model::{
    DesiredState, Instance, NodeId, Validate, VolumeId,
    cluster::WorkerSession,
    versions,
    volume::{
        Export, Growth, Source, State, Volume,
        remote::{self as protocol, Report, Snapshot},
    },
};
use rusqlite::{Connection, params};

use crate::{WorkerJournal, agent, node};

const PUT_WORKER_VOLUME: &str = "
    INSERT INTO worker_volumes (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const WORKER_VOLUME_BY_ID: &str = "SELECT record FROM worker_volumes WHERE id = ?1";

const LIST_WORKER_VOLUMES: &str = "SELECT record FROM worker_volumes ORDER BY id";

const DELETE_WORKER_VOLUME: &str = "DELETE FROM worker_volumes WHERE id = ?1";

const UPDATE_WORKER_VOLUME: &str = "UPDATE worker_volumes SET record = ?2 WHERE id = ?1";

const VOLUME_HEAD: &str = "SELECT record FROM volume_head WHERE id = 1";

const VOLUME_ERA: &str = "SELECT era FROM volume_head WHERE id = 1";

const SET_VOLUME_HEAD: &str = "UPDATE volume_head SET era = ?1, record = ?2 WHERE id = 1";

const UNCLAIMED_VOLUME_BY_ID: &str = "SELECT record FROM unclaimed_volumes WHERE id = ?1";

const LIST_UNCLAIMED_VOLUMES: &str = "SELECT record FROM unclaimed_volumes ORDER BY id";

const INSERT_UNCLAIMED_VOLUME: &str = "INSERT INTO unclaimed_volumes (id, record) VALUES (?1, ?2)";

const DELETE_UNCLAIMED_VOLUME: &str = "DELETE FROM unclaimed_volumes WHERE id = ?1";

pub(crate) fn check(connection: &Connection) -> Result<()> {
    let tx = connection.snapshot()?;
    let rows = list_worker_volumes(&tx)?;
    if let Some(snapshot) = get_head(&tx)? {
        protocol::digest(&snapshot)?;
        if node::find_identity(&tx)? != snapshot.node
            || node::get_cluster(&tx)?.map(|(cluster, _)| cluster) != Some(snapshot.cluster)
        {
            return Err(StoreError::conflict(
                "worker volume catalogue has another enrolled identity",
            ));
        }
        if snapshot.volumes.len() != rows.len()
            || snapshot.volumes.iter().any(|intent| {
                !rows.iter().any(|row| {
                    protocol::same_allocation(intent, row) && compatible(&intent.state, &row.state)
                })
            })
        {
            return Err(StoreError::conflict(
                "worker volume projection differs from accepted catalogue",
            ));
        }
    } else if !rows.is_empty() {
        return Err(StoreError::corrupt(
            "worker volume catalogue has no accepted head",
        ));
    }
    Ok(())
}

pub(crate) fn check_worker_mounts(
    connection: &Connection,
    instance: &Instance,
    node: NodeId,
) -> Result<()> {
    if instance.desired != DesiredState::Running || instance.spec.mounts.is_empty() {
        return Ok(());
    }

    let volumes = list_worker_volumes(connection)?;
    for mount in &instance.spec.mounts {
        // A fork's volume is filled from the checkpoint by the restore that starts it.
        if !volumes.iter().any(|v| {
            v.id == mount.volume
                && v.worker == node
                && (v.state == State::Ready
                    || v.state == State::Creating
                        && matches!(v.source, Some(Source::Checkpoint { .. })))
        }) {
            return Err(StoreError::conflict(
                "application mount requires ready storage accepted on this worker",
            ));
        }
    }
    Ok(())
}

fn list_worker_volumes(connection: &Connection) -> Result<Vec<Volume>> {
    records::list(connection, LIST_WORKER_VOLUMES, [])
}

// Everything whose files this worker keeps, with what the controllers don't know.
pub(crate) fn list_held(connection: &Connection) -> Result<Vec<Volume>> {
    let mut volumes = list_worker_volumes(connection)?;
    volumes.extend(records::list::<Volume>(
        connection,
        LIST_UNCLAIMED_VOLUMES,
        [],
    )?);
    Ok(volumes)
}

// Volumes that controllers from an earlier state don't have. This worker keeps
// their files, since a later state may have them again, and names them only in its
// inventory.
fn set_aside(connection: &Connection, snapshot: &Snapshot) -> Result<()> {
    for volume in list_worker_volumes(connection)? {
        if snapshot.volumes.iter().any(|next| next.id == volume.id) {
            continue;
        }

        records::execute(connection, DELETE_WORKER_VOLUME, [volume.id])?;
        if volume.state != State::Removed {
            records::execute(
                connection,
                INSERT_UNCLAIMED_VOLUME,
                params![volume.id, records::encode(&volume)?],
            )?;
        }
    }

    for next in &snapshot.volumes {
        let held: Option<Volume> = records::get(connection, UNCLAIMED_VOLUME_BY_ID, [next.id])?;
        if let Some(held) = held {
            records::execute(
                connection,
                PUT_WORKER_VOLUME,
                params![held.id, records::encode(&held)?],
            )?;
            records::execute(connection, DELETE_UNCLAIMED_VOLUME, [held.id])?;
        }
    }
    Ok(())
}

fn get_head(connection: &Connection) -> Result<Option<Snapshot>> {
    let head: Option<String> = records::one(connection, VOLUME_HEAD, [])?;
    head.map(|head| records::decode(&head)).transpose()
}

pub fn compatible(desired: &State, actual: &State) -> bool {
    match desired {
        State::Creating => matches!(
            actual,
            State::Creating | State::Ready | State::Failed { .. }
        ),
        State::Ready => *actual == State::Ready,
        State::Failed { .. } => matches!(actual, State::Failed { .. }),
        State::Deleting => matches!(actual, State::Deleting | State::Removed),
        State::Removed => *actual == State::Removed,
        // Catalogues leave out lost volumes.
        State::Lost => true,
    }
}

fn advances(old: &State, next: &State) -> bool {
    old == next
        || matches!(
            (old, next),
            (
                State::Creating,
                State::Ready | State::Failed { .. } | State::Deleting
            ) | (State::Ready | State::Failed { .. }, State::Deleting)
                | (State::Deleting, State::Removed)
        )
}

impl WorkerJournal {
    pub fn accept_volumes(&mut self, session: WorkerSession, snapshot: &Snapshot) -> Result<()> {
        protocol::digest(snapshot)?;
        let tx = self.connection.write()?;
        agent::check_session(&tx, &session)?;
        if snapshot.cluster != session.cluster || snapshot.node != session.node {
            return Err(StoreError::conflict(
                "volume catalogue belongs to another worker session",
            ));
        }

        // The leader took in what this worker has before it sent this one.
        let known: u64 = records::one(&tx, VOLUME_ERA, [])?;
        if session.era() > known {
            set_aside(&tx, snapshot)?;
        } else if let Some(previous) = get_head(&tx)? {
            for intent in previous.volumes {
                let kept = snapshot.volumes.iter().any(|next| {
                    protocol::same_allocation(&intent, next) && advances(&intent.state, &next.state)
                });
                if kept {
                    continue;
                }

                // The controller deletes a removed volume's record a day after
                // its removal, and the worker forgets it with it.
                let forgotten = intent.state == State::Removed
                    && !snapshot.volumes.iter().any(|next| next.id == intent.id);
                if !forgotten {
                    return Err(StoreError::conflict(
                        "volume catalogue loses or rewinds accepted storage identity",
                    ));
                }

                let held: Option<Volume> = records::get(&tx, WORKER_VOLUME_BY_ID, [intent.id])?;
                if held.is_some_and(|held| held.state != State::Removed) {
                    return Err(StoreError::conflict(
                        "volume catalogue drops storage the worker still holds",
                    ));
                }

                records::execute(&tx, DELETE_WORKER_VOLUME, [intent.id])?;
            }
        }

        let mut seen = HashSet::new();
        for intent in &snapshot.volumes {
            intent.spec.validate()?;
            if intent.worker != snapshot.node || !seen.insert(intent.id) {
                return Err(StoreError::invalid(
                    "volume catalogue contains duplicate or foreign storage",
                ));
            }

            let existing: Option<Volume> = records::get(&tx, WORKER_VOLUME_BY_ID, [intent.id])?;
            let value = if let Some(mut value) = existing {
                if !protocol::same_allocation(intent, &value) {
                    return Err(StoreError::conflict("volume allocation changed"));
                }

                value.grow(intent.spec.size_mib);
                if intent.state == State::Deleting && value.state != State::Removed {
                    value.state = State::Deleting;
                }

                if !compatible(&intent.state, &value.state) {
                    return Err(StoreError::conflict(
                        "volume catalogue requires missing worker history",
                    ));
                }
                value
            } else {
                // One that was removed leaves nothing here.
                if !matches!(
                    intent.state,
                    State::Creating | State::Deleting | State::Removed
                ) {
                    return Err(StoreError::conflict(
                        "existing volume has no worker provisioning history",
                    ));
                }
                intent.clone()
            };
            records::execute(
                &tx,
                PUT_WORKER_VOLUME,
                params![value.id, records::encode(&value)?],
            )?;
        }

        records::execute(
            &tx,
            SET_VOLUME_HEAD,
            params![session.era(), records::encode(snapshot)?],
        )?;
        Ok(tx.commit()?)
    }

    pub fn volume_report(&self) -> Result<Report> {
        let _snapshot = self.connection.snapshot()?;
        Ok(Report {
            protocol: versions::CLUSTER_PROTOCOL,
            digest: get_head(&self.connection)?
                .map(|head| protocol::digest(&head))
                .transpose()?,
            volumes: list_worker_volumes(&self.connection)?,
        })
    }

    pub fn list_worker_volumes(&self) -> Result<Vec<Volume>> {
        list_worker_volumes(&self.connection)
    }

    // The same with those that the controllers don't know since a restore.
    pub fn list_held_volumes(&self) -> Result<Vec<Volume>> {
        list_held(&self.connection)
    }

    // Ready volumes the controllers asked this worker to upload for a move.
    pub fn list_volume_exports(&self) -> Result<Vec<Volume>> {
        let _snapshot = self.connection.snapshot()?;
        let Some(head) = get_head(&self.connection)? else {
            return Ok(Vec::new());
        };
        let local = list_worker_volumes(&self.connection)?;
        Ok(head
            .volumes
            .into_iter()
            .filter(|volume| {
                volume
                    .moving
                    .as_ref()
                    .is_some_and(|moving| moving.export == Export::Requested)
                    && local
                        .iter()
                        .any(|held| held.id == volume.id && held.state == State::Ready)
            })
            .collect())
    }

    // Ready volumes the controllers asked this worker to back up; each
    // names its pending backup.
    pub fn list_volume_backups(&self) -> Result<Vec<Volume>> {
        let _snapshot = self.connection.snapshot()?;
        let Some(head) = get_head(&self.connection)? else {
            return Ok(Vec::new());
        };
        let local = list_worker_volumes(&self.connection)?;
        Ok(head
            .volumes
            .into_iter()
            .filter(|volume| {
                volume.backup.is_some()
                    && local
                        .iter()
                        .any(|held| held.id == volume.id && held.state == State::Ready)
            })
            .collect())
    }

    // Volumes this worker creates by importing another worker's data. A
    // fork's copy of a volume is filled by its restore instead.
    pub fn list_volume_imports(&self) -> Result<Vec<Volume>> {
        Ok(list_worker_volumes(&self.connection)?
            .into_iter()
            .filter(|volume| {
                matches!(
                    volume.source,
                    Some(Source::Volume { .. } | Source::Backup { .. })
                ) && volume.state == State::Creating
            })
            .collect())
    }

    // Records how far the file of a volume has come to its size.
    pub fn observe_volume_growth(&mut self, id: VolumeId, growing: Option<Growth>) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value: Volume =
            records::find(&tx, WORKER_VOLUME_BY_ID, [id], Resource::Volume, id)?;
        if value.growing == growing {
            return Ok(());
        }

        value.growing = growing;
        records::update(
            &tx,
            UPDATE_WORKER_VOLUME,
            params![id, records::encode(&value)?],
            Resource::Volume,
            id,
        )?;
        Ok(tx.commit()?)
    }

    pub fn observe_worker_volume(&mut self, id: VolumeId, state: State) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value: Volume =
            records::find(&tx, WORKER_VOLUME_BY_ID, [id], Resource::Volume, id)?;
        if !matches!(
            (&value.state, &state),
            (State::Creating, State::Ready | State::Failed { .. })
                | (State::Deleting, State::Removed)
        ) {
            return Ok(false);
        }

        value.state = state;
        records::update(
            &tx,
            UPDATE_WORKER_VOLUME,
            params![id, records::encode(&value)?],
            Resource::Volume,
            id,
        )?;
        tx.commit()?;
        Ok(true)
    }
}
