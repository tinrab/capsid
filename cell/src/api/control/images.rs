//! Image pulls, imports, preparations, and pruning.
use super::Owners;
use crate::{
    api::{Action, ApiError, encode},
    storage::ArtifactCache,
};
use serde_json::Value;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners {
        root,
        store,
        images,
        pruner,
        pulls,
        ..
    } = owners;
    match action {
        Action::Pull(request) => encode(pulls.start(request, images)?),
        Action::PullStatus(id) => encode(pulls.get(id)?),
        Action::Prune(request) => encode(pruner.start(request, store, images)?),
        Action::PruneStatus(id) => encode(pruner.get(id)?),
        Action::ImportImage(request, transfer) => {
            let mut guard = ArtifactCache::open(root).try_lock()?;
            let job = images.import(request)?;
            if let Some(transfer) = transfer {
                guard.consume(transfer)?;
            }
            encode(job)
        }
        Action::Images => encode(images.list()?),
        Action::Image(name) => encode(images.inspection(&name)?),
        Action::Preparation(id) => encode(images.get(id)?),
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
