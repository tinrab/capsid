use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_core::{
    Category,
    units::{GIB, MIB},
};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, NodeId, RequestId, Runtime, Valid, VolumeMountRequest,
    dataset::Dataset,
    image::build::Build,
    volume::{Filesystem, Spec, State, Volume},
};
use capsid_store::BuildOutput;

const DEFAULT_SIZE_MIB: u64 = 20 * (GIB / MIB);

const BUILDKIT: &str = "/cache";

const IMPORTED: &str = "/cache-in";

const EXPORTED: &str = "/cache-out";

// Mounts what the project's builds before left for the steps of this one.
// Answers why the build waits, if it has to.
pub(crate) fn attach(context: &mut Context<'_>, build: &mut Build) -> Result<Option<String>> {
    match build.request.runtime {
        // BuildKit can't keep its files on a volume under gVisor.
        Runtime::Gvisor => {
            attach_dataset(context, build)?;
            Ok(None)
        }
        _ => attach_volume(context, build),
    }
}

fn attach_dataset(context: &mut Context<'_>, build: &mut Build) -> Result<()> {
    let name = build.cache_name()?;
    let Some(dataset) = without_cache(own_dataset(context, &name, BuildOutput::Cache), build)?
    else {
        return Ok(());
    };
    if !context
        .store
        .inspect_dataset(dataset.id)?
        .versions
        .is_empty()
    {
        build
            .run
            .launch
            .datasets
            .push(format!("{name}={IMPORTED}").parse()?);
    }

    build
        .run
        .launch
        .datasets
        .push(format!("{name}:new={EXPORTED}").parse()?);
    Ok(())
}

// The dataset of the name, which is the builds' alone, made if there is none.
pub(crate) fn own_dataset(
    context: &mut Context<'_>,
    name: &Name,
    holds: BuildOutput,
) -> Result<Dataset> {
    let store = &mut *context.store;
    let Some(dataset) = found(store.find_dataset(name.as_str()))? else {
        return Ok(store.create_build_dataset(name, holds, context.wall)?);
    };
    if !store.use_build_storage(dataset.id, context.wall)? {
        return Err(taken("dataset", name));
    }
    Ok(dataset)
}

fn found<T>(result: Result<T, impl Into<Error>>) -> Result<Option<T>> {
    match result.map_err(Into::into) {
        Err(error) if error.is_not_found() => Ok(None),
        result => Ok(Some(result?)),
    }
}

fn taken(kind: &str, name: &Name) -> Error {
    Error::conflict(format!(
        "builds need the name {name} for a {kind} of their own, and the project has another {kind} with it"
    ))
}

fn attach_volume(context: &mut Context<'_>, build: &mut Build) -> Result<Option<String>> {
    let name = build.cache_name()?;
    let size_mib = build.request.cache_size_mib.unwrap_or(DEFAULT_SIZE_MIB);
    let Some(volume) = found(context.store.find_volume(name.as_str()))? else {
        let made = create(context, build, name, size_mib);
        return Ok(without_cache(made, build)?.map(|volume| being_made(&volume)));
    };
    if !context.store.use_build_storage(volume.id, context.wall)? {
        return Err(taken("volume", &name));
    }

    let reason = match &volume.state {
        State::Creating => return Ok(Some(being_made(&volume))),
        State::Deleting | State::Removed => {
            return Ok(Some(format!("volume {name} is being removed")));
        }
        State::Ready if volume.spec.size_mib == size_mib => {
            return mount(context, build, &volume);
        }
        State::Ready => format!("its volume had {} MiB", volume.spec.size_mib),
        State::Failed { reason } => format!("its volume failed: {reason}"),
        State::Lost => "its volume was lost with its worker".to_owned(),
    };
    context
        .store
        .remove_volume(volume.id, RequestId::new(), context.wall)?;
    build.notes.push(format!("the cache starts over: {reason}"));
    Ok(Some(format!("volume {name} is being replaced")))
}

fn being_made(volume: &Volume) -> String {
    format!("volume {} is being made for the cache", volume.spec.name)
}

fn mount(context: &Context<'_>, build: &mut Build, volume: &Volume) -> Result<Option<String>> {
    let references = context.store.volume_references(volume.id)?;
    if !references.instances.is_empty() || !references.runs.is_empty() {
        return Ok(Some(
            "the sandbox that used the cache before is being removed".to_owned(),
        ));
    }

    let candidates = placement_candidates(context.root, context.store)?;
    if candidates
        .iter()
        .any(|candidate| candidate.node == volume.worker)
    {
        build.run.launch.mounts.push(VolumeMountRequest {
            volume: volume.spec.name.to_string(),
            target: BUILDKIT.to_owned(),
            read_only: false,
        });
    } else {
        build.notes.push(
            "the build runs without its cache, whose worker takes no sandboxes at the moment"
                .to_owned(),
        );
    }
    Ok(None)
}

fn create(context: &mut Context<'_>, build: &Build, name: Name, size_mib: u64) -> Result<Volume> {
    let spec = Valid::create(Spec {
        name,
        size_mib,
        uid: 0,
        gid: 0,
        filesystem: Filesystem::default(),
        runtime: build.request.runtime,
    })?;
    let worker = place(context, build, &spec)?;
    Ok(context
        .store
        .create_build_volume(spec, worker, context.wall)?)
}

// A worker that has room for the build beside the volume, since it runs there.
fn place(context: &Context<'_>, build: &Build, spec: &Spec) -> Result<NodeId> {
    let needed = Spec {
        size_mib: spec.size_mib + u64::from(build.request.resources.writable_mib),
        ..spec.clone()
    };
    let candidates = placement_candidates(context.root, context.store)?;
    Ok(context
        .store
        .place_volume(build.project, &needed, &candidates, None)?)
}

// A build goes on without a cache for which the project or the workers have no
// room.
fn without_cache<T>(made: Result<T>, build: &mut Build) -> Result<Option<T>> {
    match made {
        Ok(made) => Ok(Some(made)),
        Err(error) if error.is_busy() || error.category() == Category::QuotaExceeded => {
            build
                .notes
                .push(format!("the build runs without a cache: {error}"));
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
