use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Instance, ProjectId, RequestId, VolumeMount, WorkloadId, WorkspaceId, WorkspaceMount,
    WorkspaceMountRequest, workspace::AttachRequest,
};
use capsid_protocol::{path, workspace::RequiredMount};
use rusqlite::Connection;

use crate::{
    controller::workspaces::{attachments::attach, find_ready},
    scope::Scope,
};

const LIST_RUNS: &str = "
    SELECT DISTINCT request
    FROM run_intents, json_each(run_intents.record, '$.workspaces') AS mount
    WHERE run_intents.name IS NOT NULL AND json_extract(mount.value, '$.workspace') = ?1";

const LIST_WORKLOADS: &str = "
    SELECT DISTINCT w.id
    FROM workloads w
    JOIN workload_revisions r ON r.workload = w.id,
    json_each(r.record, '$.workspaces') AS mount
    WHERE w.name IS NOT NULL AND json_extract(mount.value, '$.workspace') = ?1";

pub(crate) fn resolve(
    connection: &Connection,
    project: ProjectId,
    requests: &[WorkspaceMountRequest],
) -> Result<Vec<WorkspaceMount>> {
    WorkspaceMountRequest::validate_all(requests)?;
    requests
        .iter()
        .map(|request| {
            let workspace = find_ready(connection, Scope::Project(project), &request.workspace)?;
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
    blocks: &[VolumeMount],
) -> Result<()> {
    WorkspaceMount::validate_all(mounts)?;
    for mount in mounts {
        find_ready(connection, Scope::Project(project), mount.workspace)?;
        if blocks
            .iter()
            .any(|block| path::overlap(&block.target, &mount.target))
        {
            return Err(StoreError::conflict(
                "workspace target overlaps a block volume",
            ));
        }
    }
    Ok(())
}

// Attaches the workspaces that a new instance declares.
pub(crate) fn attach_declared(connection: &Connection, instance: &mut Instance) -> Result<()> {
    for mount in &instance.spec.workspaces {
        let workspace = find_ready(
            connection,
            Scope::Project(instance.project),
            mount.workspace,
        )?;
        let value = attach(
            connection,
            &workspace,
            &AttachRequest {
                request_id: RequestId::internal(),
                instance: instance.id.to_string(),
                expected_attempt: instance.attempt,
                target: mount.target.clone(),
                access: mount.access,
            },
        )?;
        instance.startup_workspaces.push(RequiredMount {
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

pub(crate) fn references(connection: &Connection, id: WorkspaceId) -> Result<References> {
    Ok(References {
        runs: records::values(connection, LIST_RUNS, [id])?,
        workloads: records::values(connection, LIST_WORKLOADS, [id])?,
    })
}
