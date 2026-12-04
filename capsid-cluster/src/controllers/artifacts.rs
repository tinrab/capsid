use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use capsid_host::{StateLayout, diagnostic};
use capsid_identity::Identity;
use capsid_model::{
    BackupId, TemplateId, TransferId,
    checkpoint::{self, Export},
    template::{self, Manifest},
    volume::backup,
};
use capsid_protocol::{ContentDigest, ErrorReport};
use capsid_authority::{Authority, ReplicatedConnection};
use capsid_store::{ControllerStore, referenced_images};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::ControllerConnections;
use capsid_bundle as bundle;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_template::transfer;
use capsid_volume::transfer as volumes;
use capsid_transfer::{Part, checkpoint as checkpoints};
use capsid_artifact::{image::{file_digest, import_manifest, transfer_objects}, ArtifactCache, ManifestSpec, WriterKind};
use capsid_error::{Error, Result};

const INTERVAL: Duration = Duration::from_secs(2);

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fetch {
    Image {
        image: ContentDigest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        object: Option<ContentDigest>,
        offset: u64,
    },
    Bundle {
        bundle: ContentDigest,
        offset: u64,
    },
    Template {
        template: TemplateId,
        part: Part,
        offset: u64,
    },
    Checkpoint {
        checkpoint: Uuid,
        part: Part,
        offset: u64,
    },
    Backup {
        backup: BackupId,
        part: Part,
        offset: u64,
    },
}

pub fn serve(root: &Path, body: &[u8]) -> Result<Vec<u8>> {
    let fetch: Fetch =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid artifact request"))?;
    let (image, object, offset) = match fetch {
        Fetch::Image {
            image,
            object,
            offset,
        } => (image, object, offset),
        Fetch::Bundle { bundle, offset } => {
            return bundle::read_chunk(root, &bundle, offset, CHUNK_BYTES);
        }
        Fetch::Template {
            template,
            part,
            offset,
        } => return transfer::read(root, template, &part, offset),
        Fetch::Checkpoint {
            checkpoint,
            part,
            offset,
        } => return checkpoints::read(root, checkpoint, &part, offset),
        Fetch::Backup {
            backup,
            part,
            offset,
        } => return volumes::read_backup(root, backup, &part, offset),
    };
    let directory = root.image(&image);
    let manifest = std::fs::read(directory.manifest())?;
    let Some(object) = object else {
        return Ok(manifest);
    };
    let objects = transfer_objects(&image, &manifest)?;
    let spec = objects
        .iter()
        .find(|spec| spec.digest == object)
        .ok_or_else(|| Error::denied("object is outside the requested image"))?;
    if offset >= spec.bytes {
        return Err(Error::invalid("artifact offset exceeds content"));
    }

    let mut file = File::open(directory.join(object.hex()))?;
    if file.metadata()?.len() != spec.bytes {
        return Err(Error::internal(
            "cached artifact length differs from its manifest",
        ));
    }

    file.seek(SeekFrom::Start(offset))?;
    let mut bytes = Vec::with_capacity(CHUNK_BYTES);
    file.take(CHUNK_BYTES as u64).read_to_end(&mut bytes)?;
    Ok(bytes)
}

pub async fn run(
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
    let (missing, bundles, templates, exported, backups, peers) = {
        let (root, authority) = (root.to_owned(), authority.clone());
        tokio::task::spawn_blocking(move || -> Result<_> {
            let controller = ReplicatedConnection::open_controller(&authority)?;
            let missing: Vec<_> = referenced_images(&controller)?
                .into_iter()
                .filter(|id| !root.image(id).manifest().exists())
                .collect();
            let store = ControllerStore::open(&authority)?;
            let references = bundle::controller_references(&store)?;
            // The leader's pruning sweeps its own bundles; this sweeps the
            // copies a follower kept of removed ones.
            bundle::sweep(&root, &references)?;
            let bundles: Vec<_> = references
                .into_iter()
                .filter(|id| !root.bundle(id).is_file())
                .collect();
            // A worker exports a checkpoint to the leader; the others copy
            // it, and every controller drops its copy once it is removed.
            let mut exported = Vec::new();
            for record in store.list_checkpoints()? {
                let Some(Export::Ready) = record.export else {
                    continue;
                };
                match (&record.state, record.manifest) {
                    (checkpoint::State::Deleting | checkpoint::State::Deleted, _) => {
                        checkpoints::discard(&root, record.id)?;
                    }
                    (_, Some(manifest)) if !checkpoints::present(&root, record.id) => {
                        exported.push(manifest);
                    }
                    _ => {}
                }
            }

            // A template is captured on one controller; the others copy it so
            // that whichever leads can start instances from it.
            let templates: Vec<_> = store
                .list_templates()?
                .into_iter()
                .filter(|record| record.state == template::State::Ready)
                .filter_map(|record| record.manifest.map(|manifest| (record.id, manifest)))
                .filter(|(id, _)| !transfer::present(&root, *id))
                .collect();
            // A backup reaches one controller; the others copy it and drop
            // the files of removed ones.
            let records = store.list_backups(None)?;
            volumes::sweep_backups(&root, &records)?;

            let backups: Vec<_> = records
                .into_iter()
                .filter(|record| record.state == backup::State::Ready)
                .filter(|record| !volumes::backup_present(&root, record.id))
                .collect();
            Ok((
                missing,
                bundles,
                templates,
                exported,
                backups,
                controller.peer_addresses(),
            ))
        })
        .await??
    };
    if (missing.is_empty()
        && bundles.is_empty()
        && templates.is_empty()
        && exported.is_empty()
        && backups.is_empty())
        || peers.is_empty()
    {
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

    // A bundle that no peer holds does not hold back the others.
    let mut unavailable = Vec::new();
    for id in bundles {
        let mut reports = Vec::new();
        for peer in &peers {
            match fetch_bundle(root, connections, &identity, peer, &id).await {
                Ok(()) => {
                    reports.clear();
                    break;
                }
                Err(error) => reports.push(format!("{peer}: {}", error.report())),
            }
        }

        if !reports.is_empty() {
            unavailable.push(format!("bundle {id} ({})", reports.join("; ")));
        }
    }

    for (id, manifest) in templates {
        let mut reports = Vec::new();
        for peer in &peers {
            match fetch_template(root, connections, &identity, peer, id, &manifest).await {
                Ok(()) => {
                    reports.clear();
                    break;
                }
                Err(error) => reports.push(format!("{peer}: {}", error.report())),
            }
        }

        if !reports.is_empty() {
            unavailable.push(format!("template {id} ({})", reports.join("; ")));
        }
    }

    let identity = &identity;
    for manifest in exported {
        let mut reports = Vec::new();
        for peer in &peers {
            let fetched =
                checkpoints::fetch(root, manifest.id, Some(&manifest), false, |part, offset| {
                    let fetch = Fetch::Checkpoint {
                        checkpoint: manifest.id,
                        part,
                        offset,
                    };
                    async move { request(connections, identity, peer, &fetch).await }
                })
                .await;
            match fetched {
                Ok(()) => {
                    reports.clear();
                    break;
                }
                Err(error) => reports.push(format!("{peer}: {}", error.report())),
            }
        }

        if !reports.is_empty() {
            unavailable.push(format!(
                "checkpoint {} ({})",
                manifest.id,
                reports.join("; ")
            ));
        }
    }

    for record in backups {
        let mut reports = Vec::new();
        for peer in &peers {
            let fetched = volumes::fetch_backup(root, &record, |part, offset| {
                let fetch = Fetch::Backup {
                    backup: record.id,
                    part,
                    offset,
                };
                async move { request(connections, identity, peer, &fetch).await }
            })
            .await;
            match fetched {
                Ok(()) => {
                    reports.clear();
                    break;
                }
                Err(error) => reports.push(format!("{peer}: {}", error.report())),
            }
        }

        if !reports.is_empty() {
            unavailable.push(format!("backup {} ({})", record.id, reports.join("; ")));
        }
    }

    if !unavailable.is_empty() {
        return Err(Error::not_found(format!(
            "unavailable from every peer: {}",
            unavailable.join("; ")
        )));
    }
    Ok(())
}

async fn fetch_bundle(
    root: &Path,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    id: &ContentDigest,
) -> Result<()> {
    let mut stream = Vec::new();
    loop {
        let bytes = request(
            connections,
            identity,
            peer,
            &Fetch::Bundle {
                bundle: id.clone(),
                offset: stream.len() as u64,
            },
        )
        .await?;
        let last = bytes.len() < CHUNK_BYTES;
        stream.extend_from_slice(&bytes);
        if stream.len() as u64 > bundle::MAX_STREAM_BYTES {
            return Err(Error::quota("bundle stream exceeds its bound"));
        }

        if last {
            break;
        }
    }

    // Storing checks the stream against its identity.
    tokio::task::block_in_place(|| bundle::store(root, id, &mut stream.as_slice()))?;
    Ok(())
}

async fn fetch_template(
    root: &Path,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    id: TemplateId,
    manifest: &Manifest,
) -> Result<()> {
    let fetch = |part, offset| Fetch::Template {
        template: id,
        part,
        offset,
    };
    let bytes = request(connections, identity, peer, &fetch(Part::Manifest, 0)).await?;
    let receiver = tokio::task::block_in_place(|| {
        transfer::Receiver::create(root, &transfer::Expected::Record(id, manifest), bytes)
    })?;
    receiver
        .pull(|part, offset| {
            let fetch = fetch(part, offset);
            async move { request(connections, identity, peer, &fetch).await }
        })
        .await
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
        &Fetch::Image {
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
                &Fetch::Image {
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

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::ffi::OsStrExt};

    use capsid_file::{Root, Snapshot};

    use super::*;

    type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

    #[test]
    fn test_a_controller_serves_a_stored_bundle_stream_in_chunks() -> Result {
        let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
        fs::write(source.path().join("main.py"), "print('hello')\n")?;
        let selected = source.path().join(".");
        let snapshot = Snapshot::capture(
            &Root::open(Path::new("/"))?,
            selected.as_os_str().as_bytes(),
            root.path(),
        )?;
        let mut stream = Vec::new();
        snapshot.send(&mut stream)?;
        let id = snapshot.tree().identity()?;
        bundle::store(root.path(), &id, &mut stream.as_slice())?;

        let request = |offset| {
            serde_json::to_vec(&Fetch::Bundle {
                bundle: id.clone(),
                offset,
            })
        };
        assert_eq!(serve(root.path(), &request(0)?)?, stream);
        assert!(serve(root.path(), &request(stream.len() as u64)?)?.is_empty());
        assert!(serve(root.path(), &request(stream.len() as u64 + 1)?).is_err());
        Ok(())
    }
}
