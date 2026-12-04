use std::str::FromStr;

use capsid_model::{
    Instance, ProjectId, RequestId, WorkloadId, WorkspaceId, WorkspaceMount, WorkspaceMountRequest,
    workspace::AttachRequest,
};
use rusqlite::Connection;

use crate::controller::workspaces::{State, StoreError, attach, find, records};

const RUN_REFERENCES: &str = "
    SELECT DISTINCT request
    FROM run_intents, json_each(run_intents.record, '$.workspaces') AS mount
    WHERE run_intents.name IS NOT NULL AND json_extract(mount.value, '$.workspace') = ?1";

const WORKLOAD_REFERENCES: &str = "
    SELECT DISTINCT w.id
    FROM workloads w
    JOIN workload_revisions r ON r.workload = w.id,
    json_each(r.record, '$.workspaces') AS mount
    WHERE w.name IS NOT NULL AND json_extract(mount.value, '$.workspace') = ?1";

pub(crate) fn resolve(
    connection: &Connection,
    project: ProjectId,
    requests: &[WorkspaceMountRequest],
) -> Result<Vec<WorkspaceMount>, StoreError> {
    WorkspaceMountRequest::validate_all(requests)?;
    requests
        .iter()
        .map(|request| {
            let workspace = find(connection, Some(project), &request.workspace)?;
            if workspace.state != State::Ready {
                return Err(StoreError::conflict("declared workspace is not ready"));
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
    project: ProjectId,
    mounts: &[WorkspaceMount],
    blocks: &[capsid_model::VolumeMount],
) -> Result<(), StoreError> {
    WorkspaceMount::validate_all(mounts)?;
    for mount in mounts {
        if find(connection, Some(project), mount.workspace)?.state != State::Ready {
            return Err(StoreError::conflict("declared workspace is not ready"));
        }
        if blocks
            .iter()
            .any(|block| capsid_protocol::path::overlap(&block.target, &mount.target))
        {
            return Err(StoreError::conflict(
                "workspace target overlaps a block volume",
            ));
        }
    }
    Ok(())
}

pub(crate) fn create(connection: &Connection, instance: &mut Instance) -> Result<(), StoreError> {
    for mount in &instance.spec.workspaces {
        let value = attach(
            connection,
            Some(instance.project),
            &mount.workspace.to_string(),
            AttachRequest {
                request_id: RequestId::internal(),
                instance: instance.id.to_string(),
                expected_attempt: instance.attempt,
                target: mount.target.clone(),
                access: mount.access,
            },
        )?;
        instance
            .startup_workspaces
            .push(capsid_protocol::workspace::RequiredMount {
                attachment: value.id,
                target: value.target,
                access: value.access,
            });
    }
    Ok(())
}

pub(crate) struct References {
    pub runs: Vec<RequestId>,
    pub workloads: Vec<WorkloadId>,
}

pub(crate) fn references(
    connection: &Connection,
    id: WorkspaceId,
) -> Result<References, StoreError> {
    Ok(References {
        runs: owners(connection, RUN_REFERENCES, id)?,
        workloads: owners(connection, WORKLOAD_REFERENCES, id)?,
    })
}

fn owners<T: FromStr>(
    connection: &Connection,
    sql: &str,
    id: WorkspaceId,
) -> Result<Vec<T>, StoreError> {
    records::values::<String>(connection, sql, [id])?
        .into_iter()
        .map(|owner| {
            owner
                .parse()
                .map_err(|_| StoreError::corrupt("workspace declaration owner"))
        })
        .collect()
}
