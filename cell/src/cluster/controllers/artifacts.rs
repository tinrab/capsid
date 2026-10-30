//! Prepared images replicated between controllers, so whichever controller
//! leads can serve every image its intent references to workers.
//!
//! Images are content addressed: a manifest is named by its digest and names
//! its objects by theirs, so a copy from any controller is verified, not
//! trusted. Each controller fetches what it lacks from its peers, the leader
//! first, and publishes it through the same cache as a local preparation.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use serde::{Deserialize, Serialize};

use super::connections;
use crate::{
    cluster::{Identity, dispatch::CHUNK_BYTES, private_read},
    domain::TransferId,
    image::{checksum, import_manifest, transfer_objects, valid_content_id},
    storage::{ArtifactCache, ManifestSpec, WriterKind},
    store::{Replicated, referenced_images},
};

/// Artifact requests between controllers.
pub(in crate::cluster) const PATH: &str = "/controller/v1/artifact";
/// How often a controller looks for referenced images it lacks.
const INTERVAL: Duration = Duration::from_secs(2);

/// One image's manifest, or one chunk of one of its objects.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::cluster) struct Fetch {
    image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    object: Option<String>,
    offset: u64,
}

/// Serve a manifest or object chunk to an authorized controller.
pub(in crate::cluster) fn serve(root: &Path, body: &[u8]) -> io::Result<Vec<u8>> {
    let fetch: Fetch = serde_json::from_slice(body)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid artifact request"))?;
    if !valid_content_id(&fetch.image) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid image identity",
        ));
    }
    let directory = root.join("images").join(&fetch.image);
    let manifest = std::fs::read(directory.join("prepared.json"))?;
    let Some(object) = fetch.object else {
        return Ok(manifest);
    };
    let objects = transfer_objects(&fetch.image, &manifest).map_err(io::Error::other)?;
    let spec = objects
        .iter()
        .find(|spec| spec.digest.hex() == object)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "object is outside the requested image",
            )
        })?;
    if fetch.offset >= spec.bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "artifact offset exceeds content",
        ));
    }
    let mut file = File::open(directory.join(&object))?;
    if file.metadata()?.len() != spec.bytes {
        return Err(io::Error::other(
            "cached artifact length differs from its manifest",
        ));
    }
    file.seek(SeekFrom::Start(fetch.offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Keep this controller's prepared images complete until the listener stops.
pub(in crate::cluster) async fn run(root: PathBuf) {
    let mut last = None;
    loop {
        let error = replicate(&root).await.err().map(|error| error.to_string());
        if error.is_some() && error != last {
            eprintln!(
                "controller artifacts: {}",
                error.as_deref().unwrap_or_default()
            );
        }
        last = error;
        tokio::time::sleep(INTERVAL).await;
    }
}

/// Fetch every referenced image this controller lacks.
async fn replicate(root: &Path) -> io::Result<()> {
    let (missing, peers) = {
        let root = root.to_owned();
        tokio::task::spawn_blocking(move || -> io::Result<_> {
            let controller = Replicated::open_controller(&root.join("controller.db"))
                .map_err(io::Error::other)?;
            let missing: Vec<_> = referenced_images(&controller)
                .map_err(io::Error::other)?
                .into_iter()
                .filter(|image| {
                    !root
                        .join("images")
                        .join(image)
                        .join("prepared.json")
                        .exists()
                })
                .collect();
            Ok((missing, controller.peer_addresses()))
        })
        .await
        .map_err(io::Error::other)??
    };
    if missing.is_empty() || peers.is_empty() {
        return Ok(());
    }
    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    let mut failure = None;
    for image in missing {
        let mut fetched = false;
        for peer in &peers {
            match fetch(root, &identity, peer, &image).await {
                Ok(()) => {
                    fetched = true;
                    break;
                }
                Err(error) => failure = Some(error),
            }
        }
        if !fetched && let Some(error) = failure.take() {
            return Err(io::Error::new(
                error.kind(),
                format!("image {image} is unavailable from every peer: {error}"),
            ));
        }
    }
    Ok(())
}

async fn request(
    root: &Path,
    identity: &Identity,
    peer: &str,
    fetch: &Fetch,
) -> io::Result<Vec<u8>> {
    let address = peer
        .parse()
        .map_err(|_| io::Error::new(io::ErrorKind::NotConnected, "controller address is unset"))?;
    connections::request(root, identity, address, PATH, fetch).await
}

/// Copy one image from `peer`, verifying the manifest and every object.
async fn fetch(root: &Path, identity: &Identity, peer: &str, image: &str) -> io::Result<()> {
    let manifest = request(
        root,
        identity,
        peer,
        &Fetch {
            image: image.to_owned(),
            object: None,
            offset: 0,
        },
    )
    .await?;
    // Checks that the manifest is the one its identity names.
    let objects = transfer_objects(image, &manifest).map_err(io::Error::other)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    let writer = tokio::task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: format!("sha256:{image}")
                    .parse()
                    .map_err(io::Error::other)?,
                bytes: manifest.len() as u64,
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        let existing = root.join("artifacts").join(object.digest.hex());
        let cached = tokio::task::block_in_place(|| -> io::Result<bool> {
            Ok(existing.is_file()
                && existing.metadata()?.len() == object.bytes
                && checksum(&existing).map_err(io::Error::other)? == object.digest.hex())
        })?;
        if cached {
            continue;
        }
        let mut staging =
            tokio::task::block_in_place(|| tempfile::NamedTempFile::new_in(writer.staging()?))?;
        let mut offset = 0;
        while offset < object.bytes {
            let bytes = request(
                root,
                identity,
                peer,
                &Fetch {
                    image: image.to_owned(),
                    object: Some(object.digest.hex().to_owned()),
                    offset,
                },
            )
            .await?;
            let expected = (object.bytes - offset).min(CHUNK_BYTES as u64) as usize;
            if bytes.len() != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "artifact chunk length differs from its manifest",
                ));
            }
            tokio::task::block_in_place(|| staging.write_all(&bytes))?;
            offset += bytes.len() as u64;
        }
        tokio::task::block_in_place(|| -> io::Result<()> {
            staging.as_file().sync_all()?;
            // Publication verifies the object's digest.
            writer.publish(object, staging.path())
        })?;
    }
    tokio::task::block_in_place(|| -> io::Result<()> {
        import_manifest(root, image, &manifest, &writer).map_err(io::Error::other)?;
        writer.finish()?;
        cache.lock()?.consume(transfer)?;
        Ok(())
    })
}
