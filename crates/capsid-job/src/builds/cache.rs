use capsid_cluster_registry::placement::placement_candidates;
use capsid_controller::Context;
use capsid_core::{
    IgnoreNotFound as _,
    units::{GIB, MIB},
};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, NodeId, RequestId, Runtime, Valid, VolumeMountRequest,
    dataset::Dataset,
    image::build::Build,
    volume::{Filesystem, Spec, State, Volume},
};
use capsid_protocol::reason;
use capsid_store::BuildOutput;

const DEFAULT_SIZE_MIB: u64 = 20 * (GIB / MIB);

// Where the wrapper in the build image finds BuildKit's files on a volume, or the
// cache that the build before exported, and leaves the one that this build exports.
const CACHE_TARGET: &str = "/cache";

const CACHE_IN_TARGET: &str = "/cache-in";

const CACHE_OUT_TARGET: &str = "/cache-out";

// Mounts what the project's builds before left for the steps of this one.
// Answers why the build waits, if it has to.
pub(crate) fn attach(context: &mut Context<'_>, build: &mut Build) -> Result<Option<String>> {
    match build.request.runtime {
        Runtime::Firecracker => attach_volume(context, build),
        // BuildKit can't keep its files on a volume under gVisor.
        Runtime::Gvisor => {
            attach_dataset(context, build)?;
            Ok(None)
        }
        runtime @ (Runtime::Docker | Runtime::Host) => Err(Error::internal(format!(
            "a build was accepted for the {runtime} runtime"
        ))),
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
            .push(format!("{name}={CACHE_IN_TARGET}").parse()?);
    }

    build
        .run
        .launch
        .datasets
        .push(format!("{name}:new={CACHE_OUT_TARGET}").parse()?);
    Ok(())
}

// The dataset of the name, which is the builds' alone, made if there is none.
pub(crate) fn own_dataset(
    context: &mut Context<'_>,
    name: &Name,
    holds: BuildOutput,
) -> Result<Dataset> {
    let store = &mut *context.store;
    let Some(dataset) = store.find_dataset(name.as_str()).ignore_not_found()? else {
        return Ok(store.create_build_dataset(name, holds, context.wall)?);
    };
    if !store.use_build_storage(dataset.id, context.wall)? {
        return Err(taken("dataset", name));
    }
    Ok(dataset)
}

fn taken(kind: &str, name: &Name) -> Error {
    Error::conflict(format!(
        "builds need the name {name} for a {kind} of their own, and the project has another {kind} with it"
    ))
}

fn attach_volume(context: &mut Context<'_>, build: &mut Build) -> Result<Option<String>> {
    let name = build.cache_name()?;
    let size_mib = build.request.cache_size_mib.unwrap_or(DEFAULT_SIZE_MIB);
    let Some(volume) = context
        .store
        .find_volume(name.as_str())
        .ignore_not_found()?
    else {
        let made = create(context, build, name, size_mib);
        return Ok(without_cache(made, build)?.map(|volume| being_made(&volume)));
    };
    if !context.store.use_build_storage(volume.id, context.wall)? {
        return Err(taken("volume", &name));
    }

    if volume.state != State::Lost && !takes_sandboxes(context, volume.worker)? {
        build.notes.push(
            "the build runs without its cache, whose worker takes no sandboxes at the moment"
                .to_owned(),
        );
        return Ok(None);
    }

    let references = context.store.volume_references(volume.id)?;
    if !references.instances.is_empty() || !references.runs.is_empty() {
        return Ok(Some(
            "the sandbox that used the cache before is being removed".to_owned(),
        ));
    }

    let reason = match &volume.state {
        State::Creating => return Ok(Some(being_made(&volume))),
        State::Deleting | State::Removed => {
            return Ok(Some(format!("volume {name} is being removed")));
        }
        State::Ready if volume.spec.size_mib == size_mib => {
            build.run.launch.mounts.push(VolumeMountRequest {
                volume: name.to_string(),
                target: CACHE_TARGET.to_owned(),
                read_only: false,
            });
            return Ok(None);
        }
        // The next one may fail too, so only the next build waits for it.
        State::Failed { reason } => {
            build.notes.push(format!(
                "the build runs without a cache, whose volume failed: {reason}"
            ));
            remove(context, &volume)?;
            return Ok(None);
        }
        State::Ready => format!("its volume had {} MiB", volume.spec.size_mib),
        State::Lost => "its volume was lost with its worker".to_owned(),
    };
    remove(context, &volume)?;
    build.notes.push(format!("the cache starts over: {reason}"));
    Ok(Some(format!("volume {name} is being replaced")))
}

fn takes_sandboxes(context: &Context<'_>, worker: NodeId) -> Result<bool> {
    let candidates = placement_candidates(context.root, context.store)?;
    Ok(candidates.iter().any(|candidate| candidate.node == worker))
}

fn remove(context: &mut Context<'_>, volume: &Volume) -> Result<()> {
    context
        .store
        .remove_volume(volume.id, RequestId::new(), context.wall)?;
    Ok(())
}

fn being_made(volume: &Volume) -> String {
    format!("volume {} is being made for the cache", volume.spec.name)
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

// A worker that has room for the volume and, since the build runs there, is large
// enough for that.
fn place(context: &Context<'_>, build: &Build, spec: &Spec) -> Result<NodeId> {
    let resources = &build.request.resources;
    let needed = Spec {
        size_mib: spec.size_mib + u64::from(resources.writable_mib),
        ..spec.clone()
    };
    let mut candidates = placement_candidates(context.root, context.store)?;
    candidates.retain(|candidate| {
        let capacity = &candidate.report.capacity;
        capacity.vcpus >= u64::from(resources.vcpus)
            && capacity.memory_total_mib > u64::from(resources.memory_mib)
    });
    Ok(context
        .store
        .place_volume(build.project, &needed, &candidates, None)?)
}

// A build goes on without a cache for which the project or the workers have no
// room.
fn without_cache<T>(made: Result<T>, build: &mut Build) -> Result<Option<T>> {
    match made {
        Ok(made) => Ok(Some(made)),
        Err(error) if error.is_temporary_refusal() => {
            build.notes.push(format!(
                "the build runs without a cache: {}",
                reason::of(&error)
            ));
            Ok(None)
        }
        Err(error) => Err(error),
    }
}
