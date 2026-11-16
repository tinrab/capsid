use rusqlite::Connection;

use super::{State, StoreError, attach, find};
use crate::{
    domain::{Instance, RequestId, WorkloadId, WorkspaceId, WorkspaceMount, WorkspaceMountRequest},
    workspace,
};

pub(crate) fn resolve(
    connection: &Connection,
    requests: &[WorkspaceMountRequest],
) -> Result<Vec<WorkspaceMount>, StoreError> {
    WorkspaceMountRequest::validate_all(requests)?;
    requests
        .iter()
        .map(|request| {
            let workspace = find(connection, &request.workspace)?;
            if workspace.state != State::Ready {
                return Err(StoreError::Conflict(
                    "declared workspace is not ready".into(),
                ));
            }
            Ok(WorkspaceMount {
                workspace: workspace.id,
                target: request.target.clone(),
                access: request.access,
            })
        })
        .collect()
}

pub(crate) fn validate(
    connection: &Connection,
    mounts: &[WorkspaceMount],
    blocks: &[crate::domain::VolumeMount],
) -> Result<(), StoreError> {
    WorkspaceMount::validate_all(mounts)?;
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

pub(crate) fn create(connection: &Connection, instance: &mut Instance) -> Result<(), StoreError> {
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

pub(crate) fn references(
    connection: &Connection,
    id: WorkspaceId,
) -> Result<(Vec<RequestId>, Vec<WorkloadId>), StoreError> {
    let mut runs = connection.prepare(
        "SELECT DISTINCT request FROM run_intents, json_each(run_intents.record,'$.workspaces') AS mount
         WHERE run_intents.name IS NOT NULL AND json_extract(mount.value,'$.workspace')=?1"
    )?;
    let runs = runs
        .query_map([id.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| {
            row?.parse()
                .map_err(|_| StoreError::Corrupt("workspace declaration owner"))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    let mut workloads = connection.prepare(
        "SELECT DISTINCT w.id FROM workloads w JOIN workload_revisions r ON r.workload=w.id,
         json_each(r.record,'$.workspaces') AS mount
         WHERE w.name IS NOT NULL AND json_extract(mount.value,'$.workspace')=?1",
    )?;
    let workloads = workloads
        .query_map([id.to_string()], |row| row.get::<_, String>(0))?
        .map(|row| {
            row?.parse()
                .map_err(|_| StoreError::Corrupt("workspace declaration owner"))
        })
        .collect::<Result<Vec<_>, StoreError>>()?;
    Ok((runs, workloads))
}
