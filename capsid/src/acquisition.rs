use std::path::Path;

use capsid_host::IgnoreNotFound;
use capsid_model::{
    Category, PreparationId, ProjectId, PullPolicy, RequestId, Runtime,
    run::{RunSource, RunStage},
    workload::AcquisitionState,
};
use capsid_protocol::image::FailureCategory;
use capsid_store::{ControllerStore, PullJournal};

use capsid_error::{Error, Result};
use crate::{preparation::{self, Availability, Preparation, PreparedRecord}, pull::{self, PullOperation, PullRequest}};
use capsid_artifact::Roots;

// Where a run or a workload revision stands in getting its prepared image.
pub(crate) enum Progress<T> {
    Ready(T),

    Waiting(RunStage),
}

pub(crate) enum Selection {
    Ready {
        preparation: PreparationId,
        image: Box<PreparedRecord>,
    },

    Pending(RunSource),
}

// Picks where a named image comes from: the local cache, a running
// preparation, or a registry pull under `pull_request`.
pub(crate) fn select(
    images: &preparation::Controller,
    project: ProjectId,
    image: &str,
    runtime: Runtime,
    pull_policy: PullPolicy,
    pull_request: RequestId,
) -> Result<Selection> {
    let entry = match images.lookup(project, image, Some(runtime)) {
        Ok(entry) => entry,
        Err(error) if error.is_not_found() => {
            if pull_policy == PullPolicy::Never {
                return Err(Error::not_found(
                    "image is not cached and pull policy is never; use capsid pull or --pull missing",
                ));
            }

            images.require_assets()?;
            return Ok(Selection::Pending(RunSource::Registry {
                reference: image.parse()?,
                pull_request,
            }));
        }
        Err(error) => return Err(error),
    };
    let preparation = entry.preparation.id;
    Ok(match prepared(entry.preparation)? {
        Progress::Ready(image) => Selection::Ready { preparation, image },
        Progress::Waiting(_) => Selection::Pending(RunSource::Preparation { preparation }),
    })
}

// Returns the preparation a source resolves to, starting its pull if needed.
pub(crate) fn preparation(
    images: &preparation::Controller,
    pulls: &mut pull::Controller,
    project: ProjectId,
    source: &RunSource,
    runtime: Runtime,
) -> Result<Progress<PreparationId>> {
    match source {
        RunSource::Template { .. } => Err(Error::internal(
            "a template source has no image preparation",
        )),
        RunSource::Preparation { preparation } => Ok(Progress::Ready(*preparation)),
        RunSource::Registry {
            reference,
            pull_request,
        } => {
            let request = PullRequest {
                request_id: *pull_request,
                reference: reference.clone(),
                runtime,
                project: Some(project),
            };
            pulled(&pulls.start(request, images)?)
        }
    }
}

fn pulled(pull: &PullOperation) -> Result<Progress<PreparationId>> {
    let stage = match &pull.state {
        pull::State::Queued { .. } => RunStage::Queued,
        pull::State::Resolving => RunStage::Resolving,
        pull::State::Transferring => RunStage::Transferring,
        pull::State::Preparing => RunStage::Preparing,
        pull::State::Failed { reason, category } => {
            return Err(failed(*category, "image acquisition", reason));
        }
        pull::State::Ready => {
            return pull
                .preparation
                .map(Progress::Ready)
                .ok_or_else(|| Error::internal("completed pull has no preparation identity"));
        }
    };
    Ok(Progress::Waiting(stage))
}

// Returns the prepared image once its preparation is ready and still cached.
pub(crate) fn prepared(preparation: Preparation) -> Result<Progress<Box<PreparedRecord>>> {
    match preparation.state {
        preparation::State::Ready { image, .. }
            if preparation.availability == Availability::Available =>
        {
            Ok(Progress::Ready(image))
        }
        preparation::State::Queued | preparation::State::Preparing { .. } => {
            Ok(Progress::Waiting(RunStage::Preparing))
        }
        preparation::State::Failed { reason, category } => {
            Err(failed(category, "image preparation", &reason))
        }
        preparation::State::Unknown { reason } => Err(Error::internal(format!(
            "image preparation is unavailable: {reason}"
        ))),
        preparation::State::Ready { .. } => Err(Error::conflict(
            "image preparation was evicted from the cache; use a fresh pull or import request",
        )),
    }
}

fn failed(category: FailureCategory, stage: &str, reason: &str) -> Error {
    Error::new(
        Category::from_failure(category),
        category.diagnostic(stage, reason),
    )
}

// Keeps the preparations and images that pending runs and acquiring workload
// revisions wait for out of pruning.
pub(crate) fn cache_roots(
    root: &Path,
    store: &ControllerStore,
    images: &preparation::Controller,
    roots: &mut Roots,
) -> Result<()> {
    let journal = PullJournal::open_existing(root)?;
    for intent in store.list_pending_runs()? {
        protect(journal.as_ref(), images, &intent.source, roots)?;
    }

    for source in store.list_revision_sources()? {
        if let AcquisitionState::Acquiring { source, .. } = source.state {
            protect(journal.as_ref(), images, &source, roots)?;
        }
    }
    Ok(())
}

fn protect(
    journal: Option<&PullJournal>,
    images: &preparation::Controller,
    source: &RunSource,
    roots: &mut Roots,
) -> Result<()> {
    let preparation = match source {
        RunSource::Template { spec, .. } => {
            roots.images.insert(spec.image.clone());
            None
        }
        RunSource::Preparation { preparation } => Some(*preparation),
        RunSource::Registry { pull_request, .. } => match journal {
            Some(journal) => pull::get(journal, *pull_request)
                .ignore_not_found()?
                .and_then(|pull| pull.preparation),
            None => None,
        },
    };
    if let Some(id) = preparation {
        let prepared = images.get(id)?;
        roots.preparations.push((prepared.id, prepared.attempt));
        if let preparation::State::Ready { image, .. } = prepared.state {
            roots.images.insert(image.id);
        }
    }
    Ok(())
}
