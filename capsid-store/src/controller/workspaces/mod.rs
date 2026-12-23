mod attachments;
mod create;
pub(crate) mod declarations;
mod observations;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, ProjectId, RequestId,
    WorkspaceAttachmentId, WorkspaceId, WorkspaceMount, WorkspaceMountRequest,
    event::{Detail, Kind as EventKind},
    time::UnixMillis,
    workspace::{
        self, AttachRequest, Attachment, CreateRequest, DetachMode, DetachRequest, Inspection,
        Intent, MountState, State, Workspace,
    },
};
use capsid_protocol::workspace::RequiredMount;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{ControllerStore, events, workspaces::attachments::apply_detach},
    named,
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

pub use self::observations::GrantReport;

const ATTEMPT_ATTACHED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM workspace_attachments
        WHERE (attempt = ?1 AND mounted) OR storage_attempt = ?1
    )";

const LIST_ATTACHMENTS: &str = "
    SELECT record FROM workspace_attachments
    WHERE (?1 IS NULL OR workspace = ?1) AND (?2 IS NULL OR instance = ?2)
    ORDER BY rowid";

const LIST_RECONCILING_ATTACHMENTS: &str =
    "SELECT record FROM workspace_attachments WHERE reconciling ORDER BY rowid";

const STORAGE_HAS_WORKSPACES: &str =
    "SELECT EXISTS(SELECT 1 FROM workspaces WHERE storage = ?1 AND state <> 'removed')";

const INSERT_WORKSPACE: &str = "
    INSERT INTO workspaces (id, project, name, storage, volume, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const UPDATE_WORKSPACE: &str =
    "UPDATE workspaces SET name = ?2, state = ?3, record = ?4 WHERE id = ?1";

const INSERT_ATTACHMENT: &str = "
    INSERT INTO workspace_attachments
        (id, workspace, instance, attempt, storage_attempt, mounted, reconciling, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)";

const UPDATE_ATTACHMENT: &str = "
    UPDATE workspace_attachments SET
        attempt = ?2, storage_attempt = ?3, mounted = ?4, reconciling = ?5, record = ?6
    WHERE id = ?1";

const ATTACHMENT_BY_ID: &str = concat!(
    "
    SELECT record FROM workspace_attachments a
    WHERE a.id = ?1 AND (?2 IS NULL OR EXISTS(
        SELECT 1 FROM workspaces w WHERE w.id = a.workspace AND ",
    in_projects!("w.project", "?2"),
    "))"
);

const LIST_CHANGING: &str = "
    SELECT record FROM workspaces WHERE state IN ('creating', 'deleting') ORDER BY rowid";

const LIST_WORKSPACES: &str = concat!(
    "
    SELECT record FROM workspaces
    WHERE name IS NOT NULL
        AND (",
    in_scope!("?1"),
    ")
    ORDER BY rowid"
);

named::named!(Workspace {
    id: WorkspaceId,
    resource: Workspace,
    table: "workspaces"
});

impl events::Evented for Workspace {
    const KIND: EventKind = EventKind::Workspace;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.id.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.name.to_string())
    }

    fn state(&self) -> String {
        self.state.kind().to_string()
    }

    // Why the storage has not created or deleted it yet.
    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        before
            .filter(|before| before.state == after.state)
            .and_then(|before| events::new_reason(before.blocked.as_ref(), after.blocked.as_ref()))
            .into_iter()
            .collect()
    }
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
        workspace: WorkspaceId,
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
    now: UnixMillis,
) -> Result<()> {
    receipts::ensure_capacity(connection, RequestKind::Workspace, scope, 0, limit, now)?;
    receipts::insert(connection, scope, RequestKind::Workspace, id, receipt, now)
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
    Ok(list_attachments(connection, None, Some(id))?
        .iter()
        .any(Attachment::protects_files))
}

pub(crate) fn startup_mounts(
    connection: &Connection,
    id: InstanceId,
) -> Result<Vec<RequiredMount>> {
    Ok(list_attachments(connection, None, Some(id))?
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
    records::exists(connection, ATTEMPT_ATTACHED, [attempt])
}

fn find(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<WorkspaceId>>,
) -> Result<Workspace> {
    named::find_named(connection, scope, target)
}

// The workspace that `target` names, once its storage has made it.
fn find_ready(
    connection: &Connection,
    scope: Scope,
    target: impl Into<Target<WorkspaceId>>,
) -> Result<Workspace> {
    let workspace = find(connection, scope, target)?;
    if workspace.state != State::Ready {
        return Err(StoreError::conflict(format!(
            "workspace {} is not ready",
            workspace.name
        )));
    }
    Ok(workspace)
}

fn find_attachment(
    connection: &Connection,
    scope: Scope,
    id: WorkspaceAttachmentId,
) -> Result<Attachment> {
    records::find(
        connection,
        ATTACHMENT_BY_ID,
        params![id, scope.glob()],
        Resource::WorkspaceAttachment,
        id,
    )
}

fn list_attachments(
    connection: &Connection,
    workspace: Option<WorkspaceId>,
    owner: Option<InstanceId>,
) -> Result<Vec<Attachment>> {
    records::list(connection, LIST_ATTACHMENTS, params![workspace, owner])
}

fn insert_workspace(connection: &Connection, value: &Workspace, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        INSERT_WORKSPACE,
        params![
            value.id,
            value.project,
            value.name,
            value.storage,
            value.volume,
            value.state.kind().as_str(),
            records::encode(value)?,
        ],
    )?;
    events::record(connection, None, value, now)
}

fn update_workspace(connection: &Connection, value: &Workspace, now: UnixMillis) -> Result<()> {
    let before = named::get_id::<Workspace>(connection, &value.id)?;
    records::update(
        connection,
        UPDATE_WORKSPACE,
        params![
            value.id,
            (!matches!(value.state, State::Removed { .. })).then_some(&value.name),
            value.state.kind().as_str(),
            records::encode(value)?,
        ],
        Resource::Workspace,
        value.id,
    )?;
    events::record(connection, before.as_ref(), value, now)
}

fn insert_attachment(connection: &Connection, value: &Attachment) -> Result<()> {
    records::execute(
        connection,
        INSERT_ATTACHMENT,
        params![
            value.id,
            value.workspace,
            value.instance,
            value.execution.attempt,
            value.execution.grant.storage_attempt(),
            value.execution.mount != MountState::Detached,
            value.protects_files(),
            records::encode(value)?,
        ],
    )?;
    Ok(())
}

fn update_attachment(connection: &Connection, value: &Attachment) -> Result<()> {
    records::update(
        connection,
        UPDATE_ATTACHMENT,
        params![
            value.id,
            value.execution.attempt,
            value.execution.grant.storage_attempt(),
            value.execution.mount != MountState::Detached,
            value.protects_files(),
            records::encode(value)?,
        ],
        Resource::WorkspaceAttachment,
        value.id,
    )
}

impl ControllerStore {
    pub fn find_workspace(&self, target: impl Into<Target<WorkspaceId>>) -> Result<Workspace> {
        find(&self.connection, self.scope, target)
    }

    // The workspaces that are being created or deleted.
    pub fn list_changing_workspaces(&self) -> Result<Vec<Workspace>> {
        records::list(&self.connection, LIST_CHANGING, [])
    }

    pub fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        records::list(&self.connection, LIST_WORKSPACES, [self.scope.glob()])
    }

    pub fn inspect_workspace(&self, target: impl Into<Target<WorkspaceId>>) -> Result<Inspection> {
        let tx = self.connection.snapshot()?;
        let workspace = find(&tx, self.scope, target)?;
        let declarations::References { runs, workloads } =
            declarations::references(&tx, workspace.id)?;
        Ok(Inspection {
            runs,
            workloads,
            attachments: list_attachments(&tx, Some(workspace.id), None)?,
            workspace,
        })
    }

    pub fn resolve_workspaces(
        &self,
        requests: &[WorkspaceMountRequest],
    ) -> Result<Vec<WorkspaceMount>> {
        let tx = self.connection.snapshot()?;
        declarations::resolve(&tx, self.project(), requests)
    }

    pub fn find_workspace_attachment(&self, id: WorkspaceAttachmentId) -> Result<Attachment> {
        find_attachment(&self.connection, self.scope, id)
    }

    pub fn list_reconciling_workspace_attachments(&self) -> Result<Vec<Attachment>> {
        records::list(&self.connection, LIST_RECONCILING_ATTACHMENTS, [])
    }

    pub fn remove_workspace(
        &mut self,
        target: impl Into<Target<WorkspaceId>>,
        request: RequestId,
        now: UnixMillis,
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
                } if target.matches(&workspace, &previous) => Some(workspace),
                _ => None,
            },
        )?;
        if let Some(workspace) = replayed {
            return named::find_id(&tx, &workspace);
        }

        let mut value = find(&tx, self.scope, &target)?;
        if matches!(value.state, State::Deleting { .. } | State::Removed { .. }) {
            return Err(StoreError::conflict(
                "workspace removal was already accepted; reuse its receipt",
            ));
        }

        if list_attachments(&tx, Some(value.id), None)?
            .iter()
            .any(Attachment::protects_files)
        {
            return Err(StoreError::busy(
                "workspace still has protected attachment references",
            ));
        }

        let references = declarations::references(&tx, value.id)?;
        if !references.runs.is_empty() || !references.workloads.is_empty() {
            return Err(StoreError::busy(
                "workspace is pinned by pending runs or retained workload declarations",
            ));
        }

        value.state = State::Deleting {
            request_id: request,
        };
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
            now,
        )?;
        update_workspace(&tx, &value, now)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(crate) fn instance_removing(connection: &Connection, owner: InstanceId) -> Result<()> {
    if records::exists(connection, STORAGE_HAS_WORKSPACES, [owner])? {
        return Err(StoreError::busy(
            "storage instance retains workspaces; delete them before removing storage",
        ));
    }

    for mut value in list_attachments(connection, None, Some(owner))? {
        if matches!(
            value.intent,
            Intent::Detached {
                mode: DetachMode::Revoke,
                ..
            }
        ) {
            continue;
        }

        apply_detach(
            &mut value,
            &DetachRequest {
                request_id: RequestId::internal(),
                mode: DetachMode::Revoke,
            },
        );
        update_attachment(connection, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
