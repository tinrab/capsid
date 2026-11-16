use std::{
    fs::{self, File},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    sync::mpsc::{self, SyncSender},
};

use cell_protocol::ContentDigest;
use cell_registry::{Credentials, RegistryClient, RegistrySession, ResolvedImage};

use super::{PLAN_LIMIT, PullOperation, SOURCE_LIMIT, Selection, controller::Event};
use crate::{
    client::transport,
    domain::TransferId,
    fault,
    host::IgnoreNotFound,
    storage::{ArtifactCache, ObjectSpec, Writer, WriterKind},
};

fn object(digest: &str, bytes: u64) -> io::Result<ObjectSpec> {
    Ok(ObjectSpec {
        digest: digest.parse().map_err(io::Error::other)?,
        bytes,
    })
}

fn source_objects(image: &ResolvedImage) -> io::Result<Vec<ObjectSpec>> {
    let mut objects = image
        .metadata()
        .iter()
        .map(|entry| {
            object(
                entry.descriptor.digest.as_ref(),
                entry.descriptor.size.get(),
            )
        })
        .collect::<io::Result<Vec<_>>>()?;
    for layer in image.layers().map_err(io::Error::other)? {
        objects.push(object(layer.digest.as_ref(), layer.size.get())?);
    }

    objects.sort_by(|a, b| a.digest.hex().cmp(b.digest.hex()));
    objects.dedup_by(|a, b| a.digest == b.digest);
    Ok(objects)
}

fn cas(root: &Path, object: &ObjectSpec) -> PathBuf {
    root.join("artifacts").join(object.digest.hex())
}

fn verified(path: &Path, object: &ObjectSpec) -> io::Result<bool> {
    let Some(file) = File::open(path).ignore_not_found()? else {
        return Ok(false);
    };
    if file.metadata()?.len() != object.bytes || ContentDigest::read(file)? != object.digest {
        return Err(io::Error::other(
            "cached registry content checksum mismatch",
        ));
    }
    Ok(true)
}

pub(crate) async fn acquire(
    root: &Path,
    client: &RegistryClient,
    job: &PullOperation,
    credentials: Option<&Credentials>,
    events: &SyncSender<Event>,
) -> io::Result<()> {
    let cache = ArtifactCache::open(root);
    let mut session = client
        .session(job.request.reference.clone(), credentials)
        .map_err(io::Error::other)?;
    let (image, selection, writer) = match &job.selection {
        Some(selection) => {
            let (image, writer) = pinned(root, &cache, job, selection)?;
            (image, selection.clone(), writer)
        }
        None => resolve(&cache, &mut session, events).await?,
    };
    fault::point(root, "pull_resolved", job.request.request_id)?;
    fetch(root, &mut session, &image, &writer).await?;
    fault::point(root, "pull_transferred", job.request.request_id)?;
    let (archive, publication) = pack(root, &cache, &image, &selection, &writer)?;
    fault::point(root, "pull_archived", job.request.request_id)?;
    events
        .send(Event::Acquired(archive, vec![writer, publication]))
        .map_err(io::Error::other)?;
    Ok(())
}

// Reloads a resolution accepted by an earlier attempt instead of resolving
// its tag again.
fn pinned(
    root: &Path,
    cache: &ArtifactCache,
    job: &PullOperation,
    selection: &Selection,
) -> io::Result<(ResolvedImage, Writer)> {
    let mut objects = selection.objects.clone();
    objects.push(selection.plan.clone());
    let writer = cache.reserve(TransferId::new(), objects, None, WriterKind::Preparation)?;
    if selection.plan.bytes > PLAN_LIMIT || !verified(&cas(root, &selection.plan), &selection.plan)?
    {
        return Err(io::Error::other(
            "pinned registry resolution is missing or invalid; refusing to resolve its tag again",
        ));
    }

    let image: ResolvedImage =
        serde_json::from_reader(File::open(cas(root, &selection.plan))?.take(PLAN_LIMIT + 1))
            .map_err(io::Error::other)?;
    if image.reference() != &job.request.reference
        || image.root().digest.as_ref() != selection.root.to_string()
        || image.manifest().digest.as_ref() != selection.manifest.to_string()
        || serde_json::to_vec(&source_objects(&image)?).map_err(io::Error::other)?
            != serde_json::to_vec(&selection.objects).map_err(io::Error::other)?
    {
        return Err(io::Error::other(
            "pinned registry resolution identity mismatch",
        ));
    }
    Ok((image, writer))
}

// Resolves the reference, stores the plan, and waits until the controller
// has durably accepted the selection.
async fn resolve(
    cache: &ArtifactCache,
    session: &mut RegistrySession,
    events: &SyncSender<Event>,
) -> io::Result<(ResolvedImage, Selection, Writer)> {
    let image = session.resolve().await.map_err(io::Error::other)?;
    let bytes = serde_json::to_vec(&image).map_err(io::Error::other)?;
    if bytes.len() as u64 > PLAN_LIMIT {
        return Err(io::Error::other("registry resolution exceeds 40 MiB"));
    }

    let plan = ObjectSpec {
        digest: ContentDigest::read(bytes.as_slice())?,
        bytes: bytes.len() as u64,
    };
    let objects = source_objects(&image)?;
    let mut reserved = objects.clone();
    reserved.push(plan.clone());
    let writer = cache.reserve(TransferId::new(), reserved, None, WriterKind::Preparation)?;
    let path = writer.staging()?.join(format!("{}.tmp", plan.digest.hex()));
    let mut file = File::create(&path)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    writer.publish(&plan, &path)?;
    let selection = Selection {
        plan,
        root: image
            .root()
            .digest
            .to_string()
            .parse()
            .map_err(io::Error::other)?,
        manifest: image
            .manifest()
            .digest
            .to_string()
            .parse()
            .map_err(io::Error::other)?,
        objects,
    };
    let (accepted, ack) = mpsc::sync_channel(1);
    events
        .send(Event::Resolved(selection.clone(), accepted))
        .map_err(io::Error::other)?;
    ack.recv().map_err(io::Error::other)?;
    Ok((image, selection, writer))
}

async fn fetch(
    root: &Path,
    session: &mut RegistrySession,
    image: &ResolvedImage,
    writer: &Writer,
) -> io::Result<()> {
    for entry in image.metadata() {
        let object = object(
            entry.descriptor.digest.as_ref(),
            entry.descriptor.size.get(),
        )?;
        if !verified(&cas(root, &object), &object)? {
            let path = writer
                .staging()?
                .join(format!("{}.tmp", object.digest.hex()));
            let mut file = File::create(&path)?;
            file.write_all(&entry.bytes)?;
            file.sync_all()?;
            writer.publish(&object, &path)?;
        }
    }

    for layer in image.layers().map_err(io::Error::other)? {
        let object = object(layer.digest.as_ref(), layer.size.get())?;
        if !verified(&cas(root, &object), &object)? {
            let path = writer
                .staging()?
                .join(format!("{}.tmp", object.digest.hex()));
            session
                .download(&layer, &path)
                .await
                .map_err(io::Error::other)?;
            writer.publish(&object, &path)?;
        }
    }
    Ok(())
}

// The transport archive is an internal derivative, not a new public format.
// Only opaque metadata/blobs are packaged; layers are unpacked in the builder.
fn pack(
    root: &Path,
    cache: &ArtifactCache,
    image: &ResolvedImage,
    selection: &Selection,
    writer: &Writer,
) -> io::Result<(ObjectSpec, Writer)> {
    let layout = writer.staging()?.join("layout");
    fs::create_dir_all(layout.join("blobs/sha256"))?;
    for object in &selection.objects {
        fs::hard_link(
            cas(root, object),
            layout.join("blobs/sha256").join(object.digest.hex()),
        )?;
    }

    fs::write(
        layout.join("oci-layout"),
        b"{\"imageLayoutVersion\":\"1.0.0\"}",
    )?;
    fs::write(
        layout.join("index.json"),
        serde_json::to_vec(&serde_json::json!({"schemaVersion":2,"manifests":[image.manifest()]}))
            .map_err(io::Error::other)?,
    )?;
    let mut file = tempfile::tempfile_in(writer.staging()?)?;
    transport::pack_layout(&layout, &mut file, SOURCE_LIMIT)?;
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
    let path = publication
        .staging()?
        .join(format!("{}.tmp", archive.digest.hex()));
    file.rewind()?;
    let mut output = File::create(&path)?;
    io::copy(&mut file, &mut output)?;
    output.sync_all()?;
    publication.publish(&archive, &path)?;
    Ok((archive, publication))
}
