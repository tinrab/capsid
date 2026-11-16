use serde_json::Value;

use super::Owners;
use crate::{
    api::{WorkspaceAction, encode},
    error::Result,
    workspace::data,
};

pub(crate) fn dispatch(action: WorkspaceAction, owners: Owners<'_>) -> Result<Value> {
    let Owners { root, store, .. } = owners;
    match action {
        WorkspaceAction::Create { request } => encode(store.create_workspace(request)?),
        WorkspaceAction::Data { source } => encode(data::select(root, store, source, None)?),
        WorkspaceAction::DataCheck { source } => {
            data::authorize(store, source, None, false)?;
            encode(())
        }
        WorkspaceAction::List => encode(store.list_workspaces()?),
        WorkspaceAction::Get { target } => encode(store.inspect_workspace(&target)?),
        WorkspaceAction::Attach { target, request } => {
            encode(store.attach_workspace(&target, request)?)
        }
        WorkspaceAction::Attachment { id } => encode(store.find_workspace_attachment(id)?),
        WorkspaceAction::Detach { id, request } => encode(store.detach_workspace(id, request)?),
        WorkspaceAction::Remove {
            target,
            request_id: request,
        } => encode(store.remove_workspace(&target, request)?),
    }
}
