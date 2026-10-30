//! Controller-side volume catalogue operations.

use super::{
    ControllerStore, StoreError, VolumeRequest, drain, failure, find_volume, resolve_mounts,
};
use crate::{
    domain::{AttemptId, InstanceId, NodeId, RequestId, VolumeId},
    remote_volumes::CAPACITY,
    volume::{Mount, MountRequest, Volume, VolumeSpec, VolumeState},
};
use rusqlite::{OptionalExtension, TransactionBehavior, params};

impl ControllerStore {
    /// Resolve one volume without exposing host backing paths.
    pub fn volume(&self, target: &str) -> Result<Volume, StoreError> {
        find_volume(&self.connection, target)
    }

    /// List retained volumes, including provisioning and deletion in progress.
    pub fn volumes(&self) -> Result<Vec<Volume>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM volumes WHERE name IS NOT NULL ORDER BY name")?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
            .collect()
    }

    pub(crate) fn volume_creation(
        &self,
        request: RequestId,
        spec: &VolumeSpec,
        worker: Option<NodeId>,
    ) -> Result<Option<Volume>, StoreError> {
        let record = self
            .connection
            .query_row(
                "SELECT record FROM requests WHERE kind='volume' AND request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        record
            .map(
                |record| match serde_json::from_str::<VolumeRequest>(&record)? {
                    VolumeRequest::Create {
                        spec: old,
                        volume,
                        worker: original,
                    } if old == *spec && original == worker => self.volume(&volume.to_string()),
                    _ => Err(StoreError::Conflict(
                        "volume request ID was already used with different input".into(),
                    )),
                },
            )
            .transpose()
    }

    /// Reserve provisioning identity and name before allocation or formatting.
    pub fn create_volume(
        &mut self,
        request: RequestId,
        spec: VolumeSpec,
    ) -> Result<Volume, StoreError> {
        self.create_volume_on(request, spec, None)
    }

    /// Bind storage identity to a node in the same transaction as its request and name.
    pub(crate) fn create_volume_on(
        &mut self,
        request: RequestId,
        spec: VolumeSpec,
        worker: Option<NodeId>,
    ) -> Result<Volume, StoreError> {
        spec.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(record) = tx
            .query_row(
                "SELECT record FROM requests WHERE kind='volume' AND request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            return match serde_json::from_str::<VolumeRequest>(&record)? {
                VolumeRequest::Create {
                    spec: old,
                    volume,
                    worker: original,
                } if old == spec && original == worker => find_volume(&tx, &volume.to_string()),
                _ => Err(StoreError::Conflict(
                    "volume request ID was already used with different input".into(),
                )),
            };
        }
        if tx
            .query_row("SELECT 1 FROM volumes WHERE name=?1", [&spec.name], |row| {
                row.get::<_, u8>(0)
            })
            .optional()?
            .is_some()
        {
            return Err(StoreError::Conflict("volume name is already in use".into()));
        }
        let pending: i64 = tx.query_row(
            "SELECT COUNT(*) FROM volumes WHERE
                json_extract(record,'$.state.kind')='creating' AND
                json_extract(record,'$.worker') IS ?1",
            [worker.map(|node| node.to_string())],
            |row| row.get(0),
        )?;
        if pending >= crate::volume::MAX_PROVISIONING_JOBS as i64 {
            return Err(StoreError::Busy("volume provisioning capacity is busy"));
        }
        if let Some(node) = worker {
            drain::admit(&tx, node)?;
            failure::admit(&tx, node)?;
            let retained: i64 = tx.query_row(
                "SELECT count(*) FROM volumes WHERE json_extract(record,'$.worker')=?1",
                [node.to_string()],
                |row| row.get(0),
            )?;
            if retained >= CAPACITY as i64 {
                return Err(StoreError::Busy(
                    "worker volume catalogue is full, including retained removal records",
                ));
            }
        }
        let volume = Volume {
            worker,
            id: VolumeId::new(),
            attempt: AttemptId::new(),
            request_id: request,
            spec,
            state: VolumeState::Creating,
        };
        tx.execute(
            "INSERT INTO volumes(id,name,record) VALUES(?1,?2,?3)",
            params![
                volume.id.to_string(),
                volume.spec.name,
                serde_json::to_string(&volume)?
            ],
        )?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('volume',?1,?2)",
            params![
                request.to_string(),
                serde_json::to_string(&VolumeRequest::Create {
                    spec: volume.spec.clone(),
                    volume: volume.id,
                    worker
                })?
            ],
        )?;
        tx.commit()?;
        Ok(volume)
    }

    /// Pin storage before starting image acquisition.
    pub(crate) fn resolve_mounts(&self, mounts: &[MountRequest]) -> Result<Vec<Mount>, StoreError> {
        resolve_mounts(&self.connection, mounts)
    }

    /// Report all retained application and pending-run references, including stops.
    pub fn volume_references(
        &self,
        volume: VolumeId,
    ) -> Result<(Vec<InstanceId>, Vec<RequestId>), StoreError> {
        let instances = self
            .list()?
            .into_iter()
            .filter(|instance| {
                instance
                    .spec
                    .mounts
                    .iter()
                    .any(|mount| mount.volume == volume)
            })
            .map(|instance| instance.id)
            .collect();
        let requests = self
            .pending_runs()?
            .into_iter()
            .filter(|intent| intent.mounts.iter().any(|mount| mount.volume == volume))
            .map(|intent| intent.request_id)
            .collect();
        Ok((instances, requests))
    }

    pub(crate) fn volume_removal(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Option<Volume>, StoreError> {
        if let Some(record) = self
            .connection
            .query_row(
                "SELECT record FROM requests WHERE kind='volume' AND request=?1",
                [request.to_string()],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            return match serde_json::from_str::<VolumeRequest>(&record)? {
                VolumeRequest::Remove {
                    volume,
                    target: original,
                } if target == original || target == volume.to_string() => {
                    self.volume(&volume.to_string()).map(Some)
                }
                _ => Err(StoreError::Conflict(
                    "volume request ID was already used for another action or volume".into(),
                )),
            };
        }
        Ok(None)
    }

    /// Reject deletion while any retained instance or pending run refers to it.
    pub fn remove_volume(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Volume, StoreError> {
        if let Some(volume) = self.volume_removal(target, request)? {
            return Ok(volume);
        }
        let mut volume = self.volume(target)?;
        if !self.volume_workspaces(volume.id)?.is_empty() {
            return Err(StoreError::Busy("volume retains shared workspaces"));
        }
        if !self.volume_workloads(volume.id)?.is_empty() {
            return Err(StoreError::Conflict(
                "volume is referenced by a declarative workload; remove that declaration first"
                    .into(),
            ));
        }
        let (instances, requests) = self.volume_references(volume.id)?;
        if !instances.is_empty() || !requests.is_empty() {
            return Err(StoreError::Conflict("volume is referenced by a retained instance or pending run; remove those references first".into()));
        }
        if volume.state != VolumeState::Removed {
            volume.state = VolumeState::Deleting;
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE volumes SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&volume)?, volume.id.to_string()],
        )?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('volume',?1,?2)",
            params![
                request.to_string(),
                serde_json::to_string(&VolumeRequest::Remove {
                    volume: volume.id,
                    target: target.to_owned()
                })?
            ],
        )?;
        tx.commit()?;
        Ok(volume)
    }

    /// Accept worker results without resurrecting a deleting or removed volume.
    pub(crate) fn observe_volume(
        &mut self,
        id: VolumeId,
        state: VolumeState,
    ) -> Result<bool, StoreError> {
        let mut volume = self.volume(&id.to_string())?;
        if !matches!(
            (&volume.state, &state),
            (
                VolumeState::Creating,
                VolumeState::Ready | VolumeState::Failed { .. }
            ) | (VolumeState::Deleting, VolumeState::Removed)
        ) {
            return Ok(false);
        }
        volume.state = state;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE volumes SET name=?1,record=?2 WHERE id=?3",
            params![
                if volume.state == VolumeState::Removed {
                    None
                } else {
                    Some(&volume.spec.name)
                },
                serde_json::to_string(&volume)?,
                id.to_string()
            ],
        )?;
        transaction.commit()?;
        Ok(true)
    }
}
