use std::{
    fs::{self, File},
    io::{self, Read, Seek},
    path::{Path, PathBuf},
    sync::mpsc::{self, SyncSender},
};

use capsid_artifact::{ArtifactCache, Writer, WriterKind, dedup_objects};
use capsid_core::{IgnoreNotFound, len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_image::{BLOBS_DIR, MAX_SOURCE_BYTES, blob_path, layout_files, pack_layout};
use capsid_model::{
    Runtime, TransferId,
    image::{
        ObjectSpec,
        pull::{Pinned, PullOperation},
    },
};
use capsid_protocol::{
    ContentDigest,
    image::{FailureCategory, ImageFailure},
};
use capsid_registry::{Credentials, RegistryClient, RegistrySession, ResolvedImage};

use crate::{
    catalog::image_limits,
    pull::{PLAN_LIMIT, controller::Event},
};

// The layers, the archive packed from them, and its copy in the cache.
const SOURCE_COPIES: u64 = 3;

fn object(digest: &str, bytes: u64) -> Result<ObjectSpec> {
    Ok(ObjectSpec {
        digest: digest.parse()?,
        bytes,
    })
}

fn source_objects(image: &ResolvedImage) -> Result<Vec<ObjectSpec>> {
    let mut objects = image
        .metadata()
        .iter()
        .map(|entry| {
            object(
                entry.descriptor.digest.as_ref(),
                entry.descriptor.size.get(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    for layer in image.layers()? {
        objects.push(object(layer.digest.as_ref(), layer.size.get())?);
    }

    dedup_objects(&mut objects)?;
    Ok(objects)
}

fn cas(root: &StateRoot, object: &ObjectSpec) -> PathBuf {
    root.artifact(&object.digest)
}

fn verified(path: &Path, object: &ObjectSpec) -> Result<bool> {
    let Some(file) = File::open(path).ignore_not_found()? else {
        return Ok(false);
    };
    if file.metadata()?.len() != object.bytes || ContentDigest::read(file)? != object.digest {
        return Err(Error::corrupt("cached registry content checksum mismatch"));
    }
    Ok(true)
}

pub(crate) async fn acquire(
    root: &StateRoot,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<&Credentials>,
    events: &SyncSender<Event>,
) -> Result<()> {
    let cache = ArtifactCache::open(root);
    let mut session = client.session(job.request.reference.clone(), credentials)?;
    let (image, selection, writer) = match &job.selection {
        Some(selection) => {
            let (image, writer) = pinned(root, &cache, job, selection)?;
            (image, selection.clone(), writer)
        }
        None => resolve(root, &cache, job, &mut session, events).await?,
    };
    fault::point(root, "pull_resolved", job.request.request_id)?;
    fetch(root, &mut session, &image, &writer).await?;
    fault::point(root, "pull_transferred", job.request.request_id)?;
    let (archive, publication) = pack(root, &cache, &image, &selection, &writer)?;
    fault::point(root, "pull_archived", job.request.request_id)?;
    // no-slop-allow: no-discarded-error -- the error is the event itself, and the message says what happened
    events
        .send(Event::Acquired(archive, vec![writer, publication]))
        .map_err(|_| Error::internal("pull controller stopped receiving events"))?;
    Ok(())
}

// Reloads a resolution accepted by an earlier attempt instead of resolving
// its tag again.
fn pinned(
    root: &StateRoot,
    cache: &ArtifactCache,
    job: &PullOperation,
    selection: &Pinned,
) -> Result<(ResolvedImage, Writer)> {
    let mut objects = selection.objects.clone();
    objects.push(selection.plan.clone());
    let writer = cache.reserve(TransferId::new(), objects, None, WriterKind::Preparation)?;
    if selection.plan.bytes > PLAN_LIMIT || !verified(&cas(root, &selection.plan), &selection.plan)?
    {
        return Err(Error::corrupt(
            "pinned registry resolution is missing or invalid; refusing to resolve its tag again",
        ));
    }

    let image: ResolvedImage =
        serde_json::from_reader(File::open(cas(root, &selection.plan))?.take(PLAN_LIMIT + 1))
            .map_err(|error| {
                Error::corrupt("the pinned registry resolution does not parse").with_source(error)
            })?;
    if image.reference() != &job.request.reference
        || image.root().digest.as_ref() != selection.root.to_string()
        || image.manifest().digest.as_ref() != selection.manifest.to_string()
        || source_objects(&image)? != selection.objects
    {
        return Err(Error::corrupt(
            "pinned registry resolution identity mismatch",
        ));
    }
    Ok((image, writer))
}

// Resolves the reference, stores the plan, and waits until the controller
// has durably accepted the selection.
async fn resolve(
    root: &StateRoot,
    cache: &ArtifactCache,
    job: &PullOperation,
    session: &mut RegistrySession,
    events: &SyncSender<Event>,
) -> Result<(ResolvedImage, Pinned, Writer)> {
    let image = session.resolve().await?;
    let bytes = serde_json::to_vec(&image)?;
    if len_u64(bytes.len()) > PLAN_LIMIT {
        return Err(Error::internal(format!(
            "registry resolution exceeds {} MiB",
            PLAN_LIMIT / MIB
        )));
    }

    let plan = ObjectSpec {
        digest: ContentDigest::read(bytes.as_slice())?,
        bytes: len_u64(bytes.len()),
    };
    let objects = source_objects(&image)?;
    check_size(root, job.request.runtime, &objects)?;
    let mut reserved = objects.clone();
    reserved.push(plan.clone());
    let writer = cache.reserve(TransferId::new(), reserved, None, WriterKind::Preparation)?;
    writer.write(&plan, &bytes)?;
    let selection = Pinned {
        plan,
        root: image.root().digest.to_string().parse()?,
        manifest: image.manifest().digest.to_string().parse()?,
        objects,
    };
    let (accepted, ack) = mpsc::sync_channel(1);
    // no-slop-allow: no-discarded-error -- the error is the event itself, and the message says what happened
    events
        .send(Event::Resolved(selection.clone(), accepted))
        .map_err(|_| Error::internal("pull controller stopped receiving events"))?;
    ack.recv().map_err(|error| {
        Error::internal("pull controller dropped the resolution").with_source(error)
    })?;
    Ok((image, selection, writer))
}

// Refuses an image before its layers are downloaded if its runtime cannot take
// it, or if its layers and the archives packed from them do not fit.
fn check_size(root: &StateRoot, runtime: Runtime, objects: &[ObjectSpec]) -> Result<()> {
    let bytes: u64 = objects.iter().map(|object| object.bytes).sum();
    let limit = image_limits(runtime).source_bytes;
    if bytes > limit {
        return Err(Error::from(ImageFailure::new(
            FailureCategory::ResourceLimit,
            format!(
                "the image has {} MiB of layers; the {runtime} runtime takes {} MiB",
                bytes / MIB,
                limit / MIB
            ),
        )));
    }

    let needed = bytes.saturating_mul(SOURCE_COPIES);
    let available = capsid_host::available_disk_bytes(root)?;
    if needed > available {
        return Err(Error::storage_full(format!(
            "the image needs {} MiB of disk to pull, and {} MiB are free",
            needed / MIB,
            available / MIB
        )));
    }
    Ok(())
}

async fn fetch(
    root: &StateRoot,
    session: &mut RegistrySession,
    image: &ResolvedImage,
    writer: &Writer,
) -> Result<()> {
    for entry in image.metadata() {
        let object = object(
            entry.descriptor.digest.as_ref(),
            entry.descriptor.size.get(),
        )?;
        if !verified(&cas(root, &object), &object)? {
            writer.write(&object, &entry.bytes)?;
        }
    }

    for layer in image.layers()? {
        let object = object(layer.digest.as_ref(), layer.size.get())?;
        if !verified(&cas(root, &object), &object)? {
            let partial = writer.partial(&object)?;
            session.download(&layer, partial.path()).await?;
            writer.publish_partial(&object, &partial)?;
        }
    }
    Ok(())
}

// The transport archive is an internal derivative, not a new public format.
// Only opaque metadata/blobs are packaged; layers are unpacked in the builder.
fn pack(
    root: &StateRoot,
    cache: &ArtifactCache,
    image: &ResolvedImage,
    selection: &Pinned,
    writer: &Writer,
) -> Result<(ObjectSpec, Writer)> {
    let layout = writer.staging()?.join("layout");
    fs::create_dir_all(layout.join(BLOBS_DIR))?;
    for object in &selection.objects {
        fs::hard_link(cas(root, object), blob_path(&layout, &object.digest))?;
    }

    for (name, bytes) in layout_files(image.manifest().clone())? {
        fs::write(layout.join(name), bytes)?;
    }

    let mut file = tempfile::tempfile_in(writer.staging()?)?;
    pack_layout(&layout, &mut file, MAX_SOURCE_BYTES)?;
    file.sync_all()?;
    file.rewind()?;
    let archive = ObjectSpec {
        bytes: file.metadata()?.len(),
        digest: ContentDigest::read(&mut file)?,
    };
    let publication = cache.reserve(
        TransferId::new(),
        vec![archive.clone()],
        None,
        WriterKind::Preparation,
    )?;
    let path = publication.staging_file(&archive)?;
    file.rewind()?;
    let mut output = File::create(&path)?;
    io::copy(&mut file, &mut output)?;
    output.sync_all()?;
    publication.publish(&archive, &path)?;
    Ok((archive, publication))
}
