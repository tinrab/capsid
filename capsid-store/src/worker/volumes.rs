use std::collections::HashSet;

use capsid_model::{
    DesiredState, Instance, NodeId, Validate, VolumeId,
    cluster::WorkerSession,
    versions,
    volume::{
        Export, State, Volume,
        remote::{self as protocol, Report, Snapshot},
    },
};
use rusqlite::{Connection, params};

use crate::worker::{StoreError, Transactions, WorkerJournal, agent, node};
use capsid_database::records;

const UPSERT_WORKER_VOLUME: &str = "
    INSERT INTO worker_volumes (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const WORKER_VOLUME: &str = "SELECT record FROM worker_volumes WHERE id = ?1";

pub fn check(connection: &Connection) -> Result<(), StoreError> {
    let tx = connection.snapshot()?;
    let rows = worker_volumes(&tx)?;
    if let Some(snapshot) = head(&tx)? {
        protocol::digest(&snapshot)?;
        if node::read_identity(&tx)? != snapshot.node
            || node::read_cluster(&tx)?.map(|c| c.0) != Some(snapshot.cluster)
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
        return Err(StoreError::conflict(
            "worker volume catalogue has no accepted head",
        ));
    }
    Ok(())
}

pub fn check_worker_mounts(
    connection: &Connection,
    instance: &Instance,
    node: NodeId,
) -> Result<(), StoreError> {
    if instance.desired != DesiredState::Running || instance.spec.mounts.is_empty() {
        return Ok(());
    }

    let volumes = worker_volumes(connection)?;
    for mount in &instance.spec.mounts {
        if !volumes
            .iter()
            .any(|v| v.id == mount.volume && v.worker == Some(node) && v.state == State::Ready)
        {
            return Err(StoreError::invalid(
                "application mount requires ready storage accepted on this worker",
            ));
        }
    }
    Ok(())
}

fn worker_volumes(connection: &Connection) -> Result<Vec<Volume>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM worker_volumes ORDER BY id",
        [],
    )
}

fn head(connection: &Connection) -> Result<Option<Snapshot>, StoreError> {
    let head: Option<String> =
        connection.query_row("SELECT record FROM volume_head WHERE id = 1", [], |row| {
            row.get(0)
        })?;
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
        // A lost worker is never sent another catalogue.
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
    pub fn accept_volumes(
        &mut self,
        session: WorkerSession,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        protocol::digest(snapshot)?;
        let tx = self.connection.write()?;
        agent::check_session(&tx, &session)?;
        if snapshot.cluster != session.cluster || snapshot.node != session.node {
            return Err(StoreError::invalid(
                "volume catalogue belongs to another worker session",
            ));
        }

        if let Some(previous) = head(&tx)? {
            for intent in previous.volumes {
                if !snapshot.volumes.iter().any(|next| {
                    protocol::same_allocation(&intent, next) && advances(&intent.state, &next.state)
                }) {
                    return Err(StoreError::invalid(
                        "volume catalogue loses or rewinds accepted storage identity",
                    ));
                }
            }
        }

        let mut seen = HashSet::new();
        for intent in &snapshot.volumes {
            intent.spec.validate()?;
            if intent.worker != Some(snapshot.node) || !seen.insert(intent.id) {
                return Err(StoreError::invalid(
                    "volume catalogue contains duplicate or foreign storage",
                ));
            }

            let existing: Option<Volume> = records::get(&tx, WORKER_VOLUME, [intent.id])?;
            let value = if let Some(mut value) = existing {
                if !protocol::same_allocation(intent, &value) {
                    return Err(StoreError::invalid("volume allocation changed"));
                }

                if intent.state == State::Deleting && value.state != State::Removed {
                    value.state = State::Deleting;
                }

                if !compatible(&intent.state, &value.state) {
                    return Err(StoreError::invalid(
                        "volume catalogue requires missing worker history",
                    ));
                }
                value
            } else {
                if !matches!(intent.state, State::Creating | State::Deleting) {
                    return Err(StoreError::invalid(
                        "existing volume has no worker provisioning history",
                    ));
                }
                intent.clone()
            };
            tx.execute(
                UPSERT_WORKER_VOLUME,
                params![value.id, records::encode(&value)?],
            )?;
        }

        tx.execute(
            "UPDATE volume_head SET record = ?1 WHERE id = 1",
            [records::encode(snapshot)?],
        )?;
        Ok(tx.commit()?)
    }

    pub fn volume_report(&self) -> Result<Report, StoreError> {
        Ok(Report {
            protocol: versions::CLUSTER_PROTOCOL,
            digest: head(&self.connection)?
                .map(|head| protocol::digest(&head))
                .transpose()?,
            volumes: worker_volumes(&self.connection)?,
        })
    }

    pub fn list_worker_volumes(&self) -> Result<Vec<Volume>, StoreError> {
        worker_volumes(&self.connection)
    }

    // Ready volumes the controllers asked this worker to upload for a move.
    pub fn list_volume_exports(&self) -> Result<Vec<Volume>, StoreError> {
        let Some(head) = head(&self.connection)? else {
            return Ok(Vec::new());
        };
        let local = worker_volumes(&self.connection)?;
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
    pub fn list_volume_backups(&self) -> Result<Vec<Volume>, StoreError> {
        let Some(head) = head(&self.connection)? else {
            return Ok(Vec::new());
        };
        let local = worker_volumes(&self.connection)?;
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

    // Volumes this worker creates by importing another worker's data.
    pub fn list_volume_imports(&self) -> Result<Vec<Volume>, StoreError> {
        Ok(worker_volumes(&self.connection)?
            .into_iter()
            .filter(|volume| volume.source.is_some() && volume.state == State::Creating)
            .collect())
    }

    pub fn observe_worker_volume(
        &mut self,
        id: VolumeId,
        state: State,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let record: String = tx.query_row(WORKER_VOLUME, [id], |row| row.get(0))?;
        let mut value: Volume = records::decode(&record)?;
        if !matches!(
            (&value.state, &state),
            (State::Creating, State::Ready | State::Failed { .. })
                | (State::Deleting, State::Removed)
        ) {
            return Ok(false);
        }

        value.state = state;
        tx.execute(
            "UPDATE worker_volumes SET record = ?1 WHERE id = ?2",
            params![records::encode(&value)?, id],
        )?;
        tx.commit()?;
        Ok(true)
    }
}
