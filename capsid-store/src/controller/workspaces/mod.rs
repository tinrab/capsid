mod attachments;
mod create;
pub(crate) mod declarations;
mod observations;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, RequestId, VolumeId,
    WorkspaceAttachmentId, WorkspaceId,
    workspace::{
        self, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Intent, State, Workspace,
    },
};
use capsid_protocol::workspace::RequiredMount;
pub use observations::GrantReport;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{ControllerStore, workspaces::attachments::apply_detach},
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

const REFERENCES_ATTEMPT: &str = "
    SELECT EXISTS(
        SELECT 1 FROM workspace_attachments
        WHERE (attempt = ?1 AND mounted) OR storage_attempt = ?1
    )";

const ATTACHMENTS: &str = "
    SELECT record FROM workspace_attachments
    WHERE (?1 IS NULL OR workspace = ?1) AND (?2 IS NULL OR instance = ?2)
    ORDER BY rowid";

const VOLUME_WORKSPACES: &str =
    "SELECT id FROM workspaces WHERE volume = ?1 AND state <> 'removed'";

const VOLUME_RESERVATIONS: &str = "
    SELECT
        COALESCE(SUM(json_extract(record, '$.quota.bytes') + ?2), 0),
        COALESCE(SUM(json_extract(record, '$.quota.inodes') + 16), 0)
    FROM workspaces
    WHERE volume = ?1 AND state <> 'removed'";

const VOLUME_RETAINED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM workspaces WHERE volume = ?1 AND state <> 'removed'
    )";

const RECONCILING_ATTACHMENTS: &str =
    "SELECT record FROM workspace_attachments WHERE reconciling ORDER BY rowid";

const RETAINS_STORAGE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM workspaces
        WHERE storage = ?1 AND state <> 'removed'
    )";

const INSERT_WORKSPACE: &str = "
    INSERT INTO workspaces (id, name, storage, volume, state, record, project)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.volume'), json_extract(?4, '$.state.kind'), ?4,
        json_extract(?4, '$.project'))";

const UPDATE_WORKSPACE: &str = "
    UPDATE workspaces SET name = ?1, state = json_extract(?2, '$.state.kind'), record = ?2
    WHERE id = ?3";

const UPDATE_ATTACHMENT: &str = "
    UPDATE workspace_attachments SET
        record = ?1,
        attempt = json_extract(?1, '$.execution.attempt'),
        storage_attempt = json_extract(?1, '$.execution.grant.storage_attempt'),
        mounted = COALESCE(json_extract(?1, '$.execution.mount.kind') <> 'detached', 0),
        reconciling = COALESCE(
            json_extract(?1, '$.intent.kind') = 'attached'
            OR json_extract(?1, '$.execution.grant.kind') <> 'revoked'
            OR json_extract(?1, '$.execution.mount.kind') <> 'detached',
            0
        )
    WHERE id = ?2";

const INSERT_ATTACHMENT: &str = "
    INSERT INTO workspace_attachments (id, workspace, instance, mounted, reconciling, record)
    VALUES (?2, ?3, ?4, 0, 0, ?1)";

const WORKSPACE_ATTACHMENT_BY_ID: &str = concat!(
    "SELECT record FROM workspace_attachments WHERE id = ?1 AND (?2 IS NULL OR EXISTS(
            SELECT 1 FROM workspaces WHERE workspaces.id = workspace_attachments.workspace
            AND ",
    in_projects!("workspaces.project", "?2"),
    "))"
);

const CHANGING: &str = "
    SELECT record FROM workspaces WHERE state IN ('creating', 'deleting') ORDER BY rowid";

const LIST_WORKSPACES: &str = concat!(
    "SELECT record FROM workspaces
            WHERE name IS NOT NULL
                AND (",
    in_scope!("?1"),
    ")
            ORDER BY rowid"
);

impl Named for Workspace {
    type Id = WorkspaceId;

    const RESOURCE: Resource = Resource::Workspace;

    const BY_ID: &'static str = concat!(
        "
        SELECT record FROM workspaces
        WHERE id = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "
        SELECT record FROM workspaces
        WHERE name = ?1
            AND (",
        in_scope!("?2"),
        ")"
    );
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create {
        input: CreateRequest,
        workspace: WorkspaceId,
    },
    Attach {
        target: String,
        input: AttachRequest,
        attachment: WorkspaceAttachmentId,
    },
    Detach {
        attachment: WorkspaceAttachmentId,
        input: DetachRequest,
    },
    Remove {
        target: String,
        workspace: WorkspaceId,
    },
}

fn insert_receipt(
    connection: &Connection,
    scope: Scope,
    id: RequestId,
    receipt: &Receipt,
    limit: u64,
) -> Result<()> {
    receipts::ensure_capacity(connection, RequestKind::Workspace, scope, 0, limit)?;
    receipts::insert(connection, scope, RequestKind::Workspace, id, receipt)
}

fn accepts_attachment(value: &Instance) -> bool {
    value.desired == DesiredState::Running
        && !matches!(
            value.observed,
            ObservedState::Stopped { .. }
                | ObservedState::Failed { .. }
                | ObservedState::Deleting
                | ObservedState::Removed
        )
}

pub(crate) fn protects_instance(connection: &Connection, id: InstanceId) -> Result<bool> {
    Ok(attachments(connection, None, Some(id))?
        .iter()
        .any(Attachment::protects_files))
}

pub(crate) fn startup_mounts(
    connection: &Connection,
    id: InstanceId,
) -> Result<Vec<RequiredMount>> {
    Ok(attachments(connection, None, Some(id))?
        .into_iter()
        .filter(|value| value.intent == Intent::Attached)
        .map(|value| RequiredMount {
            attachment: value.id,
            target: value.target,
            access: value.access,
        })
        .collect())
}

pub(crate) fn references_attempt(connection: &Connection, attempt: AttemptId) -> Result<bool> {
    records::exists(connection, REFERENCES_ATTEMPT, [attempt])
}

fn find(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<WorkspaceId>>,
) -> Result<Workspace> {
    named::find_named(connection, scope, target)
}

fn attachment(
    connection: &Connection,
    scope: Scope,
    id: WorkspaceAttachmentId,
) -> Result<Attachment> {
    records::find(
        connection,
        WORKSPACE_ATTACHMENT_BY_ID,
        params![id, scope.glob()],
        Resource::Workspace,
        id,
    )
}

fn attachments(
    connection: &Connection,
    workspace: Option<WorkspaceId>,
    owner: Option<InstanceId>,
) -> Result<Vec<Attachment>> {
    records::list(connection, ATTACHMENTS, params![workspace, owner])
}

fn update_workspace(connection: &Connection, value: &Workspace) -> Result<()> {
    records::update(
        connection,
        UPDATE_WORKSPACE,
        params![
            (!matches!(value.state, State::Removed { .. })).then_some(&value.name),
            records::encode(value)?,
            value.id
        ],
        Resource::Workspace,
        value.id,
    )
}

fn update_attachment(connection: &Connection, value: &Attachment) -> Result<()> {
    records::execute(
        connection,
        UPDATE_ATTACHMENT,
        params![records::encode(value)?, value.id],
    )?;
    Ok(())
}

fn insert_attachment(connection: &Connection, value: &Attachment) -> Result<()> {
    records::execute(
        connection,
        INSERT_ATTACHMENT,
        params![
            records::encode(value)?,
            value.id,
            value.workspace,
            value.instance
        ],
    )?;
    update_attachment(connection, value)
}

impl ControllerStore {
    pub fn list_volume_workspaces(&self, volume: VolumeId) -> Result<Vec<WorkspaceId>> {
        let ids: Vec<String> = records::values(&self.connection, VOLUME_WORKSPACES, [volume])?;
        ids.into_iter()
            .map(|id| {
                id.parse()
                    .map_err(|_| StoreError::corrupt("stored workspace identity is corrupt"))
            })
            .collect()
    }

    pub fn find_workspace(&self, target: impl Into<Target<WorkspaceId>>) -> Result<Workspace> {
        find(&self.connection, self.scope, target)
    }

    // The workspaces that are being created or deleted.
    pub fn list_changing_workspaces(&self) -> Result<Vec<Workspace>> {
        records::list(&self.connection, CHANGING, [])
    }

    pub fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        records::list(&self.connection, LIST_WORKSPACES, [self.scope.glob()])
    }

    pub fn inspect_workspace(&self, target: impl Into<Target<WorkspaceId>>) -> Result<Inspection> {
        let target = target.into();
        let tx = self.connection.snapshot()?;
        let workspace = find(&tx, self.scope, &target)?;
        let declarations::References { runs, workloads } =
            declarations::references(&tx, workspace.id)?;
        Ok(Inspection {
            runs,
            workloads,
            attachments: attachments(&tx, Some(workspace.id), None)?,
            workspace,
        })
    }

    pub fn resolve_workspaces(
        &self,
        requests: &[capsid_model::WorkspaceMountRequest],
    ) -> Result<Vec<capsid_model::WorkspaceMount>> {
        declarations::resolve(&self.connection, self.project(), requests)
    }

    pub fn find_workspace_attachment(&self, id: WorkspaceAttachmentId) -> Result<Attachment> {
        attachment(&self.connection, self.scope, id)
    }

    pub fn list_reconciling_workspace_attachments(&self) -> Result<Vec<Attachment>> {
        records::list(&self.connection, RECONCILING_ATTACHMENTS, [])
    }

    pub fn remove_workspace(
        &mut self,
        target: impl Into<Target<WorkspaceId>>,
        request: RequestId,
    ) -> Result<Workspace> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workspace,
            request,
            |old: Receipt| match old {
                Receipt::Remove {
                    target: previous,
                    workspace,
                } if target.to_string() == previous => Some(workspace),
                _ => None,
            },
        )?;
        if let Some(workspace) = replayed {
            return find(&tx, Scope::All, workspace);
        }

        let mut value = find(&tx, self.scope, &target)?;
        if matches!(value.state, State::Deleting { .. } | State::Removed { .. }) {
            return Err(StoreError::conflict(
                "workspace removal was already accepted; reuse its receipt",
            ));
        }

        if attachments(&tx, Some(value.id), None)?
            .iter()
            .any(Attachment::protects_files)
        {
            return Err(StoreError::busy(
                "workspace still has protected attachment references",
            ));
        }

        value.state = State::Deleting { request };
        let references = declarations::references(&tx, value.id)?;
        if !references.runs.is_empty() || !references.workloads.is_empty() {
            return Err(StoreError::busy(
                "workspace is pinned by pending runs or retained workload declarations",
            ));
        }

        value.blocked = Some("waiting for storage deletion".into());
        insert_receipt(
            &tx,
            self.scope,
            request,
            &Receipt::Remove {
                target: target.to_string(),
                workspace: value.id,
            },
            workspace::MAX_REQUESTS,
        )?;
        update_workspace(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(crate) fn instance_removing(connection: &Connection, owner: InstanceId) -> Result<()> {
    if records::exists(connection, RETAINS_STORAGE, [owner])? {
        return Err(StoreError::busy(
            "storage instance retains workspaces; delete them before removing storage",
        ));
    }

    for mut value in attachments(connection, None, Some(owner))? {
        if matches!(
            value.intent,
            Intent::Detached {
                mode: DetachMode::Revoke,
                ..
            }
        ) {
            continue;
        }

        let input = DetachRequest {
            request_id: RequestId::new(),
            mode: DetachMode::Revoke,
        };
        apply_detach(&mut value, &input);
        insert_receipt(
            connection,
            Scope::All,
            input.request_id,
            &Receipt::Detach {
                attachment: value.id,
                input,
            },
            workspace::MAX_REQUESTS,
        )?;
        update_attachment(connection, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
