//! Declaration pins and initial attachments share the caller's creation transaction.

use rusqlite::Connection;

use super::{State, StoreError, attach, find};
use crate::{
    domain::{Instance, RequestId, WorkloadId, WorkspaceId},
    workspace::{self, Mount, MountRequest},
};
use std::io::Error;

pub(in crate::store) fn resolve(
    connection: &Connection,
    requests: &[MountRequest],
) -> Result<Vec<Mount>, StoreError> {
    MountRequest::validate_all(requests)?;
    requests
        .iter()
        .map(|request| {
            let workspace = find(connection, &request.workspace)?;
            if workspace.state != State::Ready {
                return Err(StoreError::Conflict(
                    "declared workspace is not ready".into(),
                ));
            }
            Ok(Mount {
                workspace: workspace.id,
                target: request.target.clone(),
                access: request.access,
            })
        })
        .collect()
}

pub(in crate::store) fn validate(
    connection: &Connection,
    mounts: &[Mount],
    blocks: &[crate::volume::Mount],
) -> Result<(), StoreError> {
    Mount::validate_all(mounts)?;
    for mount in mounts {
        if find(connection, &mount.workspace.to_string())?.state != State::Ready {
            return Err(StoreError::Conflict(
                "declared workspace is not ready".into(),
            ));
        }
        if blocks
            .iter()
            .any(|block| cell_protocol::workspace::targets_overlap(&block.target, &mount.target))
        {
            return Err(StoreError::Conflict(
                "workspace target overlaps a block volume".into(),
            ));
        }
    }
    Ok(())
}

pub(in crate::store) fn create(
    connection: &Connection,
    instance: &mut Instance,
) -> Result<(), StoreError> {
    for mount in &instance.spec.workspaces {
        let value = attach(
            connection,
            &mount.workspace.to_string(),
            workspace::AttachRequest {
                request_id: RequestId::internal(),
                instance: instance.id.to_string(),
                expected_attempt: instance.attempt,
                target: mount.target.clone(),
                access: mount.access,
            },
        )?;
        instance
            .startup_workspaces
            .push(cell_protocol::workspace::RequiredMount {
                attachment: value.id.to_string(),
                target: value.target,
                access: value.access,
            });
    }
    Ok(())
}

pub(in crate::store) fn references(
    connection: &Connection,
    id: WorkspaceId,
) -> Result<(Vec<RequestId>, Vec<WorkloadId>), StoreError> {
    let mut runs = connection.prepare(
        "SELECT DISTINCT request FROM run_intents, json_each(run_intents.record,'$.workspaces') AS mount
         WHERE run_intents.name IS NOT NULL AND json_extract(mount.value,'$.workspace')=?1"
    )?;
    let runs = runs
        .query_map([id.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| Ok(row?.parse().map_err(Error::other)?))
        .collect::<Result<Vec<_>, StoreError>>()?;
    let mut workloads = connection.prepare(
        "SELECT DISTINCT w.id FROM workloads w JOIN workload_revisions r ON r.workload=w.id,
         json_each(r.record,'$.workspaces') AS mount
         WHERE w.name IS NOT NULL AND json_extract(mount.value,'$.workspace')=?1",
    )?;
    let workloads = workloads
        .query_map([id.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| Ok(row?.parse().map_err(Error::other)?))
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok((runs, workloads))
}
