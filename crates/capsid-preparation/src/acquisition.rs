use capsid_artifact::Roots;
use capsid_core::{Category, IgnoreNotFound};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image_catalog::PullJournal;
use capsid_model::{
    IMAGE_ALIAS, PreparationId, ProjectId, PullPolicy, RegistryReference, RequestId, Runtime,
    image::{
        AssetImage, Availability, Preparation, PreparedRecord, State,
        pull::{PullOperation, PullRequest, State as PullState},
    },
    project::Lineage,
    run::{RunSource, RunStage},
    workload::AcquisitionState,
};
use capsid_protocol::image::FailureCategory;
use capsid_store::ControllerStore;

use crate::{
    Controller,
    pull::{self, Puller},
};

// Where a run or a workload revision stands in getting its prepared image.
pub enum Progress<T> {
    Ready(T),

    Waiting(RunStage),
}

pub enum Selection {
    Ready {
        preparation: PreparationId,
        image: Box<PreparedRecord>,
    },

    Pending(RunSource),
}

// Picks where a named image comes from: the local cache, a running
// preparation, or a registry pull under `pull_request`.
pub fn select(
    images: &Controller,
    lineage: &Lineage,
    image: &str,
    runtime: Runtime,
    pull_policy: PullPolicy,
    pull_request: RequestId,
) -> Result<Selection> {
    let entry = match images.lookup(lineage, image, Some(runtime)) {
        Ok(entry) => entry,
        Err(error) if error.is_not_found() => {
            check_runtimes(images, lineage, image, runtime)?;
            if pull_policy == PullPolicy::Never {
                return Err(Error::not_found(
                    "image is not cached and pull policy is never; use capsid pull or --pull missing",
                ));
            }

            images.assets("image acquisition")?;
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

// Refuses a name of the project's own that has an image for other runtimes
// only, which would otherwise be looked up at a registry.
fn check_runtimes(
    images: &Controller,
    lineage: &Lineage,
    image: &str,
    runtime: Runtime,
) -> Result<()> {
    if IMAGE_ALIAS.validate(image).is_err() {
        return Ok(());
    }

    let made: Vec<String> = images
        .list(Some(lineage))?
        .into_iter()
        .filter(|entry| entry.name == image)
        .map(|entry| entry.preparation.request.runtime.to_string())
        .collect();
    if made.is_empty() {
        return Ok(());
    }
    Err(Error::conflict(format!(
        "image {image} was made for {}, not for {runtime}; build or import it with --runtime {runtime}, or write the whole name, such as {}, to pull another image",
        made.join(" and "),
        image.parse::<RegistryReference>()?
    )))
}

// Where the image of a project's script host comes from: the preparation of
// the image in the daemon's assets, which starts on first use.
pub fn script_host(
    images: &mut Controller,
    project: ProjectId,
    runtime: Runtime,
    request: RequestId,
) -> Result<Selection> {
    let preparation = images.asset_image(AssetImage::ScriptHost, project, runtime, request)?;
    let id = preparation.id;
    Ok(match prepared(preparation)? {
        Progress::Ready(image) => Selection::Ready {
            preparation: id,
            image,
        },
        Progress::Waiting(_) => Selection::Pending(RunSource::Preparation { preparation: id }),
    })
}

// Returns the preparation a source resolves to, starting its pull if needed.
pub fn preparation(
    images: &Controller,
    pulls: &mut Puller,
    project: ProjectId,
    source: &RunSource,
    runtime: Runtime,
) -> Result<Progress<PreparationId>> {
    match source {
        RunSource::Resolved { .. } => Err(Error::internal(
            "a resolved source has no image preparation",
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
            };
            pulled(&pulls.start(project, request, images)?)
        }
    }
}

fn pulled(pull: &PullOperation) -> Result<Progress<PreparationId>> {
    let stage = match &pull.state {
        PullState::Queued { .. } => RunStage::Queued,
        PullState::Resolving => RunStage::Resolving,
        PullState::Transferring => RunStage::Transferring,
        PullState::Preparing => RunStage::Preparing,
        PullState::Failed { reason, category } => {
            return Err(failed(*category, "image acquisition", reason));
        }
        PullState::Ready => {
            return pull
                .preparation
                .map(Progress::Ready)
                .ok_or_else(|| Error::internal("completed pull has no preparation identity"));
        }
    };
    Ok(Progress::Waiting(stage))
}

// Returns the prepared image once its preparation is ready and still cached.
pub fn prepared(preparation: Preparation) -> Result<Progress<Box<PreparedRecord>>> {
    match preparation.state {
        State::Ready { image, .. } if preparation.availability == Availability::Available => {
            Ok(Progress::Ready(image))
        }
        State::Queued | State::Preparing { .. } => Ok(Progress::Waiting(RunStage::Preparing)),
        State::Failed { reason, category } => Err(failed(category, "image preparation", &reason)),
        State::Unknown { reason } => Err(Error::internal(format!(
            "image preparation is unavailable: {reason}"
        ))),
        State::Ready { .. } => Err(Error::conflict(
            "image preparation was evicted from the cache; use a fresh pull or import request",
        )),
    }
}

fn failed(category: FailureCategory, stage: &str, reason: &str) -> Error {
    Error::failure(Category::from(category), category.diagnostic(stage, reason))
}

// Keeps the preparations and images that pending runs and acquiring workload
// revisions wait for out of pruning.
pub(crate) fn protect(
    root: &StateRoot,
    store: &ControllerStore,
    images: &Controller,
    roots: &mut Roots,
) -> Result<()> {
    let journal = PullJournal::open_existing(root)?;
    for source in list_waiting_sources(store)? {
        protect_source(journal.as_ref(), images, &source, roots)?;
    }
    Ok(())
}

// Where the images come from that pending runs and acquiring workload
// revisions wait for.
pub(crate) fn list_waiting_sources(store: &ControllerStore) -> Result<Vec<RunSource>> {
    let runs = store.list_pending_runs()?;
    let revisions = store.list_revision_sources()?;
    let acquiring = revisions
        .into_iter()
        .filter_map(|source| match source.state {
            AcquisitionState::Acquiring { source, .. } => Some(source),
            _ => None,
        });
    Ok(runs
        .into_iter()
        .map(|intent| intent.source)
        .chain(acquiring)
        .collect())
}

fn protect_source(
    journal: Option<&PullJournal>,
    images: &Controller,
    source: &RunSource,
    roots: &mut Roots,
) -> Result<()> {
    let preparation = match source {
        RunSource::Resolved { spec, .. } => {
            roots.images.insert(spec.image.clone());
            None
        }
        RunSource::Preparation { preparation } => Some(*preparation),
        RunSource::Registry { pull_request, .. } => match journal {
            Some(journal) => pull::find(journal, *pull_request)
                .ignore_not_found()?
                .and_then(|pull| pull.preparation),
            None => None,
        },
    };
    if let Some(id) = preparation {
        let prepared = images.find(id)?;
        roots.preparations.push((prepared.id, prepared.attempt));
        if let State::Ready { image, .. } = prepared.state {
            roots.images.insert(image.id);
        }
    }
    Ok(())
}
