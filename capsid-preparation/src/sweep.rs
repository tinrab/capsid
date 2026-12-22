use capsid_error::Result;
use capsid_model::{RequestId, run::RunSource, time::UnixMillis};
use capsid_store::ControllerStore;

use crate::{Controller, acquisition, pruning::Pruner, pull::Puller};

// Deletes the records of imports, pulls, and prunes that ended a day ago, and
// the preparations that no image name points at and no run can use.
pub fn sweep(
    store: &ControllerStore,
    images: &mut Controller,
    pulls: &mut Puller,
    pruner: &mut Pruner,
    now: UnixMillis,
) -> Result<()> {
    let awaited: Vec<RequestId> = acquisition::list_waiting_sources(store)?
        .into_iter()
        .filter_map(|source| match source {
            RunSource::Registry { pull_request, .. } => Some(pull_request),
            RunSource::Resolved { .. } | RunSource::Preparation { .. } => None,
        })
        .collect();
    pulls.sweep(&awaited, now)?;
    images.sweep(now)?;
    pruner.sweep(now)
}
