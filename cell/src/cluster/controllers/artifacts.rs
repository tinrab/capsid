use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use cell_host::{StateLayout, diagnostic};
use cell_identity::Identity;
use cell_model::TransferId;
use cell_protocol::{ContentDigest, ErrorReport};
use cell_store::{Authority, ReplicatedConnection, referenced_images};
use serde::{Deserialize, Serialize};

use super::ControllerConnections;
use crate::{
    cluster::{dispatch::CHUNK_BYTES, transport::Route},
    error::{Error, Result},
    image::{file_digest, import_manifest, transfer_objects},
    storage::{ArtifactCache, ManifestSpec, WriterKind},
};

const INTERVAL: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fetch {
    image: ContentDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    object: Option<ContentDigest>,
    offset: u64,
}

pub(crate) fn serve(root: &Path, body: &[u8]) -> Result<Vec<u8>> {
    let fetch: Fetch =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid artifact request"))?;
    let directory = root.image(&fetch.image);
    let manifest = std::fs::read(directory.manifest())?;
    let Some(object) = fetch.object else {
        return Ok(manifest);
    };
    let objects = transfer_objects(&fetch.image, &manifest)?;
    let spec = objects
        .iter()
        .find(|spec| spec.digest == object)
        .ok_or_else(|| Error::denied("object is outside the requested image"))?;
    if fetch.offset >= spec.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(object.hex()))?;
    if file.metadata()?.len() != spec.bytes {
        return Err(Error::internal(
            "cached artifact length differs from its manifest",
        ));
    }

    file.seek(SeekFrom::Start(fetch.offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub(crate) async fn run(
    root: PathBuf,
    authority: Authority,
    connections: Arc<ControllerConnections>,
) {
    let mut last = None;
    loop {
        let error = replicate(&root, &authority, &connections)
            .await
            .err()
            .map(|error| error.report().to_string());
        if error.is_some() && error != last {
            diagnostic::error!(
                "controller artifacts: {}",
                error.as_deref().unwrap_or_default()
            );
        }

        last = error;
        tokio::time::sleep(INTERVAL).await;
    }
}

async fn replicate(
    root: &Path,
    authority: &Authority,
    connections: &ControllerConnections,
) -> Result<()> {
    let (missing, peers) = {
        let (root, authority) = (root.to_owned(), authority.clone());
        tokio::task::spawn_blocking(move || -> Result<_> {
            let controller = ReplicatedConnection::open_controller(&authority)?;
            let missing: Vec<_> = referenced_images(&controller)?
                .into_iter()
                .filter(|id| !root.image(id).manifest().exists())
                .collect();
            Ok((missing, controller.peer_addresses()))
        })
        .await??
    };
    if missing.is_empty() || peers.is_empty() {
        return Ok(());
    }

    let identity = Identity::load(root)?;
    let mut failure = None;
    for image in missing {
        let mut fetched = false;
        let mut reports = Vec::new();
        for peer in &peers {
            match fetch(root, connections, &identity, peer, &image).await {
                Ok(()) => {
                    fetched = true;
                    break;
                }
                Err(error) => {
                    reports.push(format!("{peer}: {}", error.report()));
                    failure = Some(error);
                }
            }
        }
        if !fetched && let Some(error) = failure.take() {
            return Err(error.context(format!(
                "image {image} is unavailable from every peer ({})",
                reports.join("; ")
            )));
        }
    }
    Ok(())
}

async fn request(
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    fetch: &Fetch,
) -> Result<Vec<u8>> {
    let address = super::controller_address(peer)?;
    connections
        .request(identity, address, Route::ControllerArtifact, fetch)
        .await
}

async fn fetch(
    root: &Path,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    image: &ContentDigest,
) -> Result<()> {
    let manifest = request(
        connections,
        identity,
        peer,
        &Fetch {
            image: image.clone(),
            object: None,
            offset: 0,
        },
    )
    .await?;
    // Checks that the manifest is the one its identity names.
    let objects = transfer_objects(image, &manifest)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    let writer = tokio::task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: image.clone(),
                bytes: manifest.len() as u64,
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        let existing = root.artifact(&object.digest);
        let cached = tokio::task::block_in_place(|| -> Result<bool> {
            Ok(existing.is_file()
                && existing.metadata()?.len() == object.bytes
                && file_digest(&existing)? == object.digest)
        })?;
        if cached {
            continue;
        }

        let mut staging = tokio::task::block_in_place(|| -> Result<_> {
            Ok(tempfile::NamedTempFile::new_in(writer.staging()?)?)
        })?;
        let mut offset = 0;
        while offset < object.bytes {
            let bytes = request(
                connections,
                identity,
                peer,
                &Fetch {
                    image: image.clone(),
                    object: Some(object.digest.clone()),
                    offset,
                },
            )
            .await?;
            let expected = (object.bytes - offset).min(CHUNK_BYTES as u64) as usize;
            if bytes.len() != expected {
                return Err(Error::invalid(
                    "artifact chunk length differs from its manifest",
                ));
            }

            tokio::task::block_in_place(|| staging.write_all(&bytes))?;
            offset += bytes.len() as u64;
        }

        tokio::task::block_in_place(|| -> Result<()> {
            staging.as_file().sync_all()?;
            // Publication verifies the object's digest.
            writer.publish(object, staging.path())
        })?;
    }
    tokio::task::block_in_place(|| -> Result<()> {
        import_manifest(root, image, &manifest, &writer)?;
        writer.finish()?;
        cache.lock()?.consume(transfer)?;
        Ok(())
    })
}
