use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use cell_model::TransferId;
use cell_protocol::ErrorReport;
use serde::{Deserialize, Serialize};

use super::ControllerConnections;
use crate::{
    cluster::{Identity, dispatch::CHUNK_BYTES, private_read, transport::Route},
    diagnostic,
    error::{Error, Result},
    host::StateLayout,
    image::{checksum, import_manifest, transfer_objects, valid_content_id},
    storage::{ArtifactCache, ManifestSpec, WriterKind},
    store::{ReplicatedConnection, referenced_images},
};

const INTERVAL: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fetch {
    image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    object: Option<String>,
    offset: u64,
}

pub(crate) fn serve(root: &Path, body: &[u8]) -> Result<Vec<u8>> {
    let fetch: Fetch =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid artifact request"))?;
    if !valid_content_id(&fetch.image) {
        return Err(Error::invalid("invalid image identity"));
    }

    let directory = root.join("images").join(&fetch.image);
    let manifest = std::fs::read(directory.join("prepared.json"))?;
    let Some(object) = fetch.object else {
        return Ok(manifest);
    };
    let objects = transfer_objects(&fetch.image, &manifest)?;
    let spec = objects
        .iter()
        .find(|spec| spec.digest.hex() == object)
        .ok_or_else(|| Error::denied("object is outside the requested image"))?;
    if fetch.offset >= spec.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(&object))?;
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

pub(crate) async fn run(root: PathBuf, connections: Arc<ControllerConnections>) {
    let mut last = None;
    loop {
        let error = replicate(&root, &connections)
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

async fn replicate(root: &Path, connections: &ControllerConnections) -> Result<()> {
    let (missing, peers) = {
        let root = root.to_owned();
        tokio::task::spawn_blocking(move || -> Result<_> {
            let controller = ReplicatedConnection::open_controller(&root.controller_db())?;
            let missing: Vec<_> = referenced_images(&controller)?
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
        .await??
    };
    if missing.is_empty() || peers.is_empty() {
        return Ok(());
    }

    let identity: Identity = private_read(&root.join("cluster/identity.json"))?;
    let mut failure = None;
    for image in missing {
        let mut fetched = false;
        for peer in &peers {
            match fetch(root, connections, &identity, peer, &image).await {
                Ok(()) => {
                    fetched = true;
                    break;
                }
                Err(error) => failure = Some(error),
            }
        }
        if !fetched && let Some(error) = failure.take() {
            return Err(error.context(format!("image {image} is unavailable from every peer")));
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
    image: &str,
) -> Result<()> {
    let manifest = request(
        connections,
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
    let objects = transfer_objects(image, &manifest)?;
    let cache = ArtifactCache::open(root);
    let transfer = TransferId::new();
    let writer = tokio::task::block_in_place(|| {
        cache.reserve(
            transfer,
            objects.clone(),
            Some(ManifestSpec {
                digest: format!("sha256:{image}").parse()?,
                bytes: manifest.len() as u64,
            }),
            WriterKind::Transfer,
        )
    })?;
    for object in &objects {
        let existing = root.join("artifacts").join(object.digest.hex());
        let cached = tokio::task::block_in_place(|| -> Result<bool> {
            Ok(existing.is_file()
                && existing.metadata()?.len() == object.bytes
                && checksum(&existing)? == object.digest.hex())
        })?;
        if cached {
            continue;
        }

        let mut staging =
            tokio::task::block_in_place(|| tempfile::NamedTempFile::new_in(writer.staging()?))?;
        let mut offset = 0;
        while offset < object.bytes {
            let bytes = request(
                connections,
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
