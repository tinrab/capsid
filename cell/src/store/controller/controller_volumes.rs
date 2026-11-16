use rusqlite::{Connection, params};

use super::{
    ControllerStore, Selector, StoreError, drain, failure, find_volume,
    receipts::{self, RequestKind},
    records, resolve_mounts,
};
use crate::{
    domain::{AttemptId, InstanceId, NodeId, RequestId, VolumeId, VolumeMount, VolumeMountRequest},
    remote_volumes::CAPACITY,
    volume::{Volume, VolumeSpec, VolumeState},
};

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Receipt {
    Create {
        spec: VolumeSpec,
        volume: VolumeId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worker: Option<NodeId>,
    },
    Remove {
        volume: VolumeId,
        target: String,
    },
}

const PROVISIONING: &str = "
    SELECT COUNT(*) FROM volumes
    WHERE json_extract(record, '$.state.kind') = 'creating'
        AND json_extract(record, '$.worker') IS ?1";

const RETAINED_ON_WORKER: &str =
    "SELECT COUNT(*) FROM volumes WHERE json_extract(record, '$.worker') = ?1";

fn receipt(connection: &Connection, request: RequestId) -> Result<Option<Receipt>, StoreError> {
    receipts::get(connection, RequestKind::Volume, request)
}

fn created(
    connection: &Connection,
    request: RequestId,
    spec: &VolumeSpec,
    worker: Option<NodeId>,
) -> Result<Option<Volume>, StoreError> {
    receipt(connection, request)?
        .map(|receipt| match receipt {
            Receipt::Create {
                spec: old,
                volume,
                worker: original,
            } if old == *spec && original == worker => find_volume(connection, &volume.to_string()),
            _ => Err(StoreError::Conflict(
                "volume request ID was already used with different input".into(),
            )),
        })
        .transpose()
}

impl ControllerStore {
    pub fn find_volume(&self, target: impl Selector) -> Result<Volume, StoreError> {
        let target = &*target.selector();
        find_volume(&self.connection, target)
    }

    pub fn list_volumes(&self) -> Result<Vec<Volume>, StoreError> {
        records::list(
            &self.connection,
            "SELECT record FROM volumes WHERE name IS NOT NULL ORDER BY name",
            [],
        )
    }

    pub(crate) fn replay_create_volume(
        &self,
        request: RequestId,
        spec: &VolumeSpec,
        worker: Option<NodeId>,
    ) -> Result<Option<Volume>, StoreError> {
        created(&self.connection, request, spec, worker)
    }

    pub fn create_volume(
        &mut self,
        request: RequestId,
        spec: VolumeSpec,
    ) -> Result<Volume, StoreError> {
        self.create_volume_on(request, spec, None)
    }

    pub(crate) fn create_volume_on(
        &mut self,
        request: RequestId,
        spec: VolumeSpec,
        worker: Option<NodeId>,
    ) -> Result<Volume, StoreError> {
        spec.validate()?;
        let tx = self.connection.write()?;
        if let Some(volume) = created(&tx, request, &spec, worker)? {
            return Ok(volume);
        }

        if records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM volumes WHERE name = ?1)",
            [&spec.name],
        )? {
            return Err(StoreError::Conflict("volume name is already in use".into()));
        }

        records::ensure_capacity(
            &tx,
            PROVISIONING,
            [worker],
            crate::volume::MAX_PROVISIONING_JOBS as u64,
            StoreError::Busy("volume provisioning capacity is busy"),
        )?;
        if let Some(node) = worker {
            drain::admit(&tx, node)?;
            failure::admit(&tx, node)?;
            records::ensure_capacity(
                &tx,
                RETAINED_ON_WORKER,
                [node],
                CAPACITY as u64,
                StoreError::Busy(
                    "worker volume catalogue is full, including retained removal records",
                ),
            )?;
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
            "INSERT INTO volumes (id, name, record) VALUES (?1, ?2, ?3)",
            params![volume.id, volume.spec.name, records::encode(&volume)?],
        )?;
        receipts::insert(
            &tx,
            RequestKind::Volume,
            request,
            &Receipt::Create {
                spec: volume.spec.clone(),
                volume: volume.id,
                worker,
            },
        )?;
        tx.commit()?;
        Ok(volume)
    }

    pub(crate) fn resolve_mounts(
        &self,
        mounts: &[VolumeMountRequest],
    ) -> Result<Vec<VolumeMount>, StoreError> {
        resolve_mounts(&self.connection, mounts)
    }

    pub fn volume_references(
        &self,
        volume: VolumeId,
    ) -> Result<(Vec<InstanceId>, Vec<RequestId>), StoreError> {
        let instances = self
            .list_instances()?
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
            .list_pending_runs()?
            .into_iter()
            .filter(|intent| intent.mounts.iter().any(|mount| mount.volume == volume))
            .map(|intent| intent.request_id)
            .collect();
        Ok((instances, requests))
    }

    pub(crate) fn replay_remove_volume(
        &self,
        target: &str,
        request: RequestId,
    ) -> Result<Option<Volume>, StoreError> {
        if let Some(receipt) = receipt(&self.connection, request)? {
            return match receipt {
                Receipt::Remove {
                    volume,
                    target: original,
                } if target == original || target == volume.to_string() => {
                    self.find_volume(volume).map(Some)
                }
                _ => Err(StoreError::Conflict(
                    "volume request ID was already used for another action or volume".into(),
                )),
            };
        }
        Ok(None)
    }

    pub fn remove_volume(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Volume, StoreError> {
        if let Some(volume) = self.replay_remove_volume(target, request)? {
            return Ok(volume);
        }

        let mut volume = self.find_volume(target)?;
        if !self.list_volume_workspaces(volume.id)?.is_empty() {
            return Err(StoreError::Busy("volume retains shared workspaces"));
        }

        if !self.list_volume_workloads(volume.id)?.is_empty() {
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

        let tx = self.connection.write()?;
        tx.execute(
            "UPDATE volumes SET record = ?1 WHERE id = ?2",
            params![records::encode(&volume)?, volume.id],
        )?;
        receipts::insert(
            &tx,
            RequestKind::Volume,
            request,
            &Receipt::Remove {
                volume: volume.id,
                target: target.to_owned(),
            },
        )?;
        tx.commit()?;
        Ok(volume)
    }

    pub(crate) fn observe_volume(
        &mut self,
        id: VolumeId,
        state: VolumeState,
    ) -> Result<bool, StoreError> {
        let mut volume = self.find_volume(id)?;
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
        let tx = self.connection.write()?;
        tx.execute(
            "UPDATE volumes SET name = ?1, record = ?2 WHERE id = ?3",
            params![
                if volume.state == VolumeState::Removed {
                    None
                } else {
                    Some(&volume.spec.name)
                },
                records::encode(&volume)?,
                id
            ],
        )?;
        tx.commit()?;
        Ok(true)
    }
}
