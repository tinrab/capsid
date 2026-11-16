use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, encode},
    error::Result,
    workspace::data,
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value> {
    let Owners { root, store, .. } = owners;
    match action {
        Action::WorkspaceCreate(request) => encode(store.create_workspace(request)?),
        Action::WorkspaceData(source) => encode(data::select(root, store, source, None)?),
        Action::WorkspaceDataCheck(source) => {
            data::authorize(store, source, None, false)?;
            encode(())
        }
        Action::Workspaces => encode(store.list_workspaces()?),
        Action::Workspace(target) => encode(store.inspect_workspace(&target)?),
        Action::WorkspaceAttach(target, request) => {
            encode(store.attach_workspace(&target, request)?)
        }
        Action::WorkspaceAttachment(id) => encode(store.find_workspace_attachment(id)?),
        Action::WorkspaceDetach(id, request) => encode(store.detach_workspace(id, request)?),
        Action::WorkspaceRemove(target, request) => {
            encode(store.remove_workspace(&target, request)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
