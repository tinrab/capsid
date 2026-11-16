use serde_json::Value;

use super::Owners;
use crate::{
    api::{ImageAction, encode},
    error::Result,
    storage::ArtifactCache,
};

pub(crate) fn dispatch(action: ImageAction, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        store,
        images,
        pruner,
        pulls,
        ..
    } = owners;
    match action {
        ImageAction::Pull { request } => encode(pulls.start(request, images)?),
        ImageAction::PullStatus { request_id: id } => encode(pulls.get(id)?),
        ImageAction::Prune { request } => encode(pruner.start(request, store, images)?),
        ImageAction::PruneStatus { request_id: id } => encode(pruner.get(id)?),
        ImageAction::Import { request, transfer } => {
            let mut guard = ArtifactCache::open(root).try_lock()?;
            let job = images.import(request)?;
            if let Some(transfer) = transfer {
                guard.consume(transfer)?;
            }
            encode(job)
        }
        ImageAction::List => encode(images.list()?),
        ImageAction::Get { target: name } => encode(images.inspection(&name)?),
        ImageAction::Preparation { id } => encode(images.get(id)?),
    }
}
