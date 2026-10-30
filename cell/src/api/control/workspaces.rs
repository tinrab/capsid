//! Shared workspaces and their attachments.

use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    workspace::data,
};
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners { root, store, .. } = owners;
    match action {
        Action::WorkspaceCreate(request) => encode(store.create_workspace(request)?),
        Action::WorkspaceData(source) => encode(data::select(root, store, source, None)?),
        Action::WorkspaceDataCheck(source) => {
            data::authorize(store, source, None, false)?;
            encode(())
        }
        Action::Workspaces => encode(store.workspaces()?),
        Action::Workspace(target) => encode(store.inspect_workspace(&target)?),
        Action::WorkspaceAttach(target, request) => {
            encode(store.attach_workspace(&target, request)?)
        }
        Action::WorkspaceAttachment(id) => encode(store.workspace_attachment(id)?),
        Action::WorkspaceDetach(id, request) => encode(store.detach_workspace(id, request)?),
        Action::WorkspaceRemove(target, request) => {
            encode(store.remove_workspace(&target, request)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
