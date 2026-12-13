use std::{
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
};

use capsid_artifact::{
    ArtifactCache, ManifestSpec, RENEW_INTERVAL, Writer, WriterKind,
    image::{file_digest, import_manifest, transfer_objects},
};
use capsid_bundle as bundle;
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::{len_u64, throttle::Every};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{TransferId, image::ObjectSpec};
use capsid_protocol::ContentDigest;
use tokio::task;

// One chunk of an object of a prepared image this host holds.
pub(crate) fn read_object_chunk(
    root: &StateRoot,
    image: &ContentDigest,
    object: &ContentDigest,
    offset: u64,
) -> Result<Vec<u8>> {
    let directory = root.image(image);
    let manifest = fs::read(directory.manifest())?;
    let objects = transfer_objects(image, &manifest)?;
    let spec = objects
        .iter()
        .find(|spec| &spec.digest == object)
        .ok_or_else(|| Error::denied("artifact is outside the requested image"))?;
    if offset >= spec.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let file = File::open(directory.join(object.hex()))?;
    if file.metadata()?.len() != spec.bytes {
        return Err(Error::internal(
            "cached artifact length differs from its manifest",
        ));
    }
    Ok(read_chunk(file, offset)?)
}

pub(crate) fn read_chunk(mut file: File, offset: u64) -> io::Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(len_u64(CHUNK_BYTES)).read_to_end(&mut bytes)?;
    Ok(bytes)
}

// Copies a prepared image into this host's cache, reading each object it
// lacks a chunk at a time with `chunk(object, offset)`. Callers run it on a
// multi-thread runtime, since the cache work blocks in place.
pub(crate) async fn fetch_image<F, R>(
    root: &StateRoot,
    image: &ContentDigest,
    manifest: &[u8],
    mut chunk: F,
) -> Result<()>
where
    F: FnMut(&ContentDigest, u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    // Checks that the manifest is the one its identity names.
    let objects = transfer_objects(image, manifest)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    // Blocking work stays inside this task, so cancellation joins the cache
    // lease owner after publication ends.
    let writer = task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: image.clone(),
                bytes: len_u64(manifest.len()),
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        copy_object(root, &writer, object, |offset| {
            chunk(&object.digest, offset)
        })
        .await?;
    }
    task::block_in_place(|| -> Result<()> {
        import_manifest(root, image, manifest, &writer)?;
        writer.finish()?;
        cache.lock()?.consume(transfer)?;
        Ok(())
    })
}

// Copies the archive of an image into this host's cache.
pub(crate) async fn fetch_archive<F, R>(
    root: &StateRoot,
    object: &ObjectSpec,
    chunk: F,
) -> Result<()>
where
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    let writer = task::block_in_place(|| {
        cache.reserve(transfer, vec![object.clone()], None, WriterKind::Transfer)
    })?;
    copy_object(root, &writer, object, chunk).await?;
    task::block_in_place(|| -> Result<()> {
        writer.finish()?;
        cache.lock()?.consume(transfer)
    })
}

// Copies an object that the cache lacks, after the part that an earlier copy
// left.
async fn copy_object<F, R>(
    root: &StateRoot,
    writer: &Writer,
    object: &ObjectSpec,
    mut chunk: F,
) -> Result<()>
where
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let existing = root.artifact(&object.digest);
    let cached = task::block_in_place(|| -> Result<bool> {
        Ok(existing.is_file()
            && existing.metadata()?.len() == object.bytes
            && file_digest(&existing)? == object.digest)
    })?;
    if cached {
        return Ok(());
    }

    let (partial, mut file, mut offset) = task::block_in_place(|| -> Result<_> {
        let partial = writer.partial(object)?;
        let file = File::options()
            .append(true)
            .create(true)
            .open(partial.path())?;
        let mut held = file.metadata()?.len();
        if held > object.bytes {
            file.set_len(0)?;
            held = 0;
        }

        Ok((partial, file, held))
    })?;
    let mut renewal = Every::new(RENEW_INTERVAL);
    while offset < object.bytes {
        let bytes = chunk(offset).await?;
        let expected = (object.bytes - offset).min(len_u64(CHUNK_BYTES));
        if len_u64(bytes.len()) != expected {
            return Err(Error::invalid(
                "artifact chunk length differs from its manifest",
            ));
        }

        task::block_in_place(|| -> Result<()> {
            file.write_all(&bytes)?;
            if renewal.due() {
                writer.renew()?;
            }
            Ok(())
        })?;
        offset += expected;
    }

    task::block_in_place(|| -> Result<()> {
        file.sync_all()?;
        drop(file);
        // Publication verifies the object's digest, and renews first: a
        // resumed object may need no chunk.
        writer.renew()?;
        writer.publish_partial(object, &partial)
    })
}

// Copies a code bundle into this host's store, reading its stream a chunk at
// a time with `chunk(offset)`.
pub(crate) async fn fetch_bundle<F, R>(
    root: &StateRoot,
    id: &ContentDigest,
    mut chunk: F,
) -> Result<()>
where
    F: FnMut(u64) -> R,
    R: Future<Output = Result<Vec<u8>>>,
{
    let mut stream = Vec::new();
    loop {
        let bytes = chunk(len_u64(stream.len())).await?;
        let last = bytes.len() < CHUNK_BYTES;
        stream.extend_from_slice(&bytes);
        if len_u64(stream.len()) > bundle::MAX_ARCHIVE_BYTES {
            return Err(Error::quota_exceeded("bundle archive exceeds its bound"));
        }

        if last {
            break;
        }
    }

    // Storing checks the archive against its identity.
    task::block_in_place(|| bundle::store(root, id, &mut stream.as_slice()))?;
    Ok(())
}
