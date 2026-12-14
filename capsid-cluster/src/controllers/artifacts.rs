use std::{
    collections::BTreeSet,
    fs::{self, File},
    sync::Arc,
    time::Duration,
};

use capsid_artifact::{
    blob::{self, Blobs},
    payload,
};
use capsid_authority::Authority;
use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_core::{Category, ErrorReport, diagnostic, throttle::Every};
use capsid_dataset::{self as dataset, Key};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Identity;
use capsid_model::{
    BackupId, CheckpointId, ProjectId,
    checkpoint::{self, Export},
    image::ObjectSpec,
    volume::backup,
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use capsid_transfer::{Part, Retention};
use capsid_volume::backup as volume_backup;
use serde::{Deserialize, Serialize};
use tokio::{task, time};

use crate::{
    artifacts::{self, read_chunk, read_object_chunk},
    controllers::{
        ControllerConnections,
        blobs::{self, Blob},
        controller_address,
    },
};

const INTERVAL: Duration = Duration::from_secs(2);

// A sweep reads the manifest of every dataset version and lists every blob.
const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Fetch {
    Image {
        image: ContentDigest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        object: Option<ContentDigest>,
        offset: u64,
    },
    // The archive that an image was prepared from.
    Archive {
        archive: ContentDigest,
        offset: u64,
    },
    ArchiveSize {
        archive: ContentDigest,
    },
    Bundle {
        bundle: ContentDigest,
        offset: u64,
    },
    Dataset {
        version: Key,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file: Option<ContentDigest>,
        offset: u64,
    },
    // The input or result of a function call.
    Payload {
        payload: ContentDigest,
    },
    Checkpoint {
        checkpoint: CheckpointId,
        part: Part,
        offset: u64,
    },
    Backup {
        backup: BackupId,
        part: Part,
        offset: u64,
    },
    // A blob of a bucket object.
    Blob {
        project: ProjectId,
        digest: ContentDigest,
        offset: u64,
    },
}

pub fn serve(root: &StateRoot, body: &[u8]) -> Result<Vec<u8>> {
    let fetch: Fetch =
        serde_json::from_slice(body).map_err(|_| Error::invalid("invalid artifact request"))?;
    let (image, object, offset) = match fetch {
        Fetch::Image {
            image,
            object,
            offset,
        } => (image, object, offset),
        Fetch::Archive { archive, offset } => {
            return Ok(read_chunk(File::open(root.artifact(&archive))?, offset)?);
        }
        Fetch::ArchiveSize { archive } => {
            let bytes = fs::metadata(root.artifact(&archive))?.len();
            return Ok(serde_json::to_vec(&bytes)?);
        }
        Fetch::Bundle { bundle, offset } => {
            return bundle::read_chunk(root, &bundle, offset, CHUNK_BYTES);
        }
        Fetch::Dataset {
            version,
            file,
            offset,
        } => return dataset::read(root, &version, file.as_ref(), offset, CHUNK_BYTES),
        Fetch::Payload { payload } => return Ok(fs::read(root.payload(&payload))?),
        Fetch::Checkpoint {
            checkpoint,
            part,
            offset,
        } => return checkpoints::read(root, checkpoint, &part, offset),
        Fetch::Backup {
            backup,
            part,
            offset,
        } => return volume_backup::read(root, backup, &part, offset),
        Fetch::Blob {
            project,
            digest,
            offset,
        } => return blobs::read(root, project, &digest, offset),
    };
    match object {
        Some(object) => read_object_chunk(root, &image, &object, offset),
        None => Ok(fs::read(root.image(&image).manifest())?),
    }
}

pub async fn run(root: StateRoot, authority: Authority, connections: Arc<ControllerConnections>) {
    let mut last = None;
    let mut swept = Every::new(SWEEP_INTERVAL);
    loop {
        let error = replicate(&root, &authority, &connections, swept.due())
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
        time::sleep(INTERVAL).await;
    }
}

async fn replicate(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    sweep: bool,
) -> Result<()> {
    let (missing, archives, bundles, datasets, payloads, exported, backups, bucket_blobs, peers) = {
        let (root, authority) = (root.to_owned(), authority.clone());
        task::spawn_blocking(move || -> Result<_> {
            let store = ControllerStore::open(&authority)?;
            let missing: Vec<_> = store
                .referenced_images()?
                .into_iter()
                .filter(|id| !root.image(id).manifest().exists())
                .collect();
            // The leader may have pruned an archive on purpose. A follower keeps
            // a copy, so that `commit` and `push` work once it leads.
            let archives: BTreeSet<_> = if store.is_leader() {
                BTreeSet::new()
            } else {
                store
                    .named_images()?
                    .into_iter()
                    .map(|named| named.preparation.request.archive)
                    .filter(|archive| !root.artifact(archive).exists())
                    .collect()
            };
            let references = store.referenced_bundles()?;
            // The leader's pruning sweeps its own bundles; this sweeps the
            // copies a follower kept of removed ones.
            bundle::sweep(&root, &references)?;
            let bundles: Vec<_> = references
                .into_iter()
                .filter(|id| !root.bundle(id).is_file())
                .collect();
            let versions = store
                .dataset_versions()?
                .into_iter()
                .map(|version| Key {
                    project: version.project,
                    manifest: version.manifest,
                })
                .collect();
            if sweep {
                dataset::sweep(&root, &versions)?;
            }

            let datasets: Vec<_> = versions
                .into_iter()
                .filter(|key| !dataset::holds(&root, key))
                .collect();
            let files = store.call_files()?;
            payload::sweep(&root, &files)?;
            let payloads: Vec<_> = files
                .into_iter()
                .filter(|digest| !root.payload(digest).is_file())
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

            // A backup reaches one controller; the others copy it and drop
            // the files of removed ones.
            let records = store.list_backups(None)?;
            volume_backup::sweep(&root, &records)?;

            let backups: Vec<_> = records
                .into_iter()
                .filter(|record| record.state == backup::State::Ready)
                .filter(|record| !volume_backup::present(&root, record.id))
                .collect();
            // Every controller holds the blobs of every object; a write waited
            // only for a majority of them.
            let named = store.bucket_blobs()?;
            if sweep {
                blob::sweep(&root, &named, blob::GRACE)?;
            }

            let bucket_blobs: Vec<_> = named
                .into_iter()
                .filter(|((project, digest), _)| !Blobs::of(&root, *project).holds(digest))
                .collect();
            Ok((
                missing,
                archives,
                bundles,
                datasets,
                payloads,
                exported,
                backups,
                bucket_blobs,
                store.peer_addresses(),
            ))
        })
        .await??
    };
    if (missing.is_empty()
        && archives.is_empty()
        && bundles.is_empty()
        && datasets.is_empty()
        && payloads.is_empty()
        && exported.is_empty()
        && backups.is_empty()
        && bucket_blobs.is_empty())
        || peers.is_empty()
    {
        return Ok(());
    }

    let identity = &Identity::load(root)?;
    for image in &missing {
        let fetched = first_peer(&peers, |peer| {
            fetch_image(root, connections, identity, peer, image)
        })
        .await;
        if let Err(Unavailable { reports, error }) = fetched {
            return Err(Error::failure(
                error.category(),
                format!("image {image} is unavailable from every peer ({reports})"),
            )
            .with_source(*error));
        }
    }

    // A bundle that no peer holds does not hold back the others.
    let mut unavailable = Vec::new();
    for archive in &archives {
        let fetched = first_peer(&peers, |peer| async move {
            let size = Fetch::ArchiveSize {
                archive: archive.clone(),
            };
            let size = request(connections, identity, peer, &size).await?;
            let object = ObjectSpec {
                digest: archive.clone(),
                bytes: serde_json::from_slice(&size)?,
            };
            artifacts::fetch_archive(root, &object, move |offset| {
                let fetch = Fetch::Archive {
                    archive: archive.clone(),
                    offset,
                };
                async move { request(connections, identity, peer, &fetch).await }
            })
            .await
        })
        .await;
        // Every controller may have pruned it, as `commit` then says.
        if let Err(Unavailable { reports, error }) = fetched
            && error.category() != Category::NotFound
        {
            unavailable.push(format!("archive {archive} ({reports})"));
        }
    }

    for id in &bundles {
        let fetched = first_peer(&peers, |peer| {
            artifacts::fetch_bundle(root, id, move |offset| {
                let fetch = Fetch::Bundle {
                    bundle: id.clone(),
                    offset,
                };
                async move { request(connections, identity, peer, &fetch).await }
            })
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("bundle {id} ({reports})"));
        }
    }

    for key in &datasets {
        let fetched = first_peer(&peers, |peer| {
            dataset::fetch(root, key, move |file, offset| {
                let fetch = Fetch::Dataset {
                    version: key.clone(),
                    file,
                    offset,
                };
                async move { request(connections, identity, peer, &fetch).await }
            })
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("dataset version {} ({reports})", key.manifest));
        }
    }

    for digest in &payloads {
        let fetched = first_peer(&peers, |peer| async move {
            let fetch = Fetch::Payload {
                payload: digest.clone(),
            };
            let data = request(connections, identity, peer, &fetch).await?;
            payload::receive(root, digest, &data)
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("content {digest} of a call ({reports})"));
        }
    }

    for manifest in &exported {
        let fetched = first_peer(&peers, |peer| {
            checkpoints::fetch(
                root,
                manifest.id,
                Some(manifest),
                Retention::Keep,
                move |part, offset| {
                    let fetch = Fetch::Checkpoint {
                        checkpoint: manifest.id,
                        part,
                        offset,
                    };
                    async move { request(connections, identity, peer, &fetch).await }
                },
            )
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("checkpoint {} ({reports})", manifest.id));
        }
    }

    for record in &backups {
        let fetched = first_peer(&peers, |peer| {
            volume_backup::fetch(root, record, move |part, offset| {
                let fetch = Fetch::Backup {
                    backup: record.id,
                    part,
                    offset,
                };
                async move { request(connections, identity, peer, &fetch).await }
            })
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("backup {} ({reports})", record.id));
        }
    }

    for ((project, digest), bytes) in &bucket_blobs {
        let fetched = first_peer(&peers, |peer| {
            blobs::copy_from(
                root,
                connections,
                identity,
                peer,
                Blob {
                    project: *project,
                    digest,
                    bytes: *bytes,
                },
            )
        })
        .await;
        if let Err(Unavailable { reports, .. }) = fetched {
            unavailable.push(format!("blob {digest} of a bucket ({reports})"));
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

// What every peer answered when none had an artifact.
struct Unavailable {
    reports: String,

    error: Box<Error>,
}

// Tries each peer in turn until one succeeds.
async fn first_peer<'a, F, R>(peers: &'a [String], mut attempt: F) -> Result<(), Unavailable>
where
    F: FnMut(&'a str) -> R,
    R: Future<Output = Result<()>>,
{
    let mut reports = Vec::new();
    let mut last = None;
    for peer in peers {
        match attempt(peer).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                reports.push(format!("{peer}: {}", error.report()));
                last = Some(error);
            }
        }
    }
    Err(Unavailable {
        reports: reports.join("; "),
        error: Box::new(last.unwrap_or_else(|| Error::not_found("no controller peer is known"))),
    })
}

async fn request(
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
    fetch: &Fetch,
) -> Result<Vec<u8>> {
    let address = controller_address(peer)?;
    connections
        .request(identity, address, Route::ControllerArtifact, fetch)
        .await
}

async fn fetch_image(
    root: &StateRoot,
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
    artifacts::fetch_image(root, image, &manifest, |object, offset| {
        let fetch = Fetch::Image {
            image: image.clone(),
            object: Some(object.clone()),
            offset,
        };
        async move { request(connections, identity, peer, &fetch).await }
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::{fs, os::unix::ffi::OsStrExt, path::Path};

    use capsid_core::{len_u64, testing::Result};
    use capsid_file::{Root, Snapshot};

    use super::*;

    #[test]
    fn test_a_controller_serves_a_stored_bundle_archive_in_chunks() -> Result {
        let (root, source) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let state = StateRoot::new(root.path());
        fs::write(source.path().join("main.py"), "print('hello')\n")?;
        let selected = source.path().join(".");
        let snapshot = Snapshot::capture(
            &Root::open(Path::new("/"))?,
            selected.as_os_str().as_bytes(),
            root.path(),
        )?;
        let mut archive = Vec::new();
        snapshot.write_archive(&mut archive)?;
        let id = ContentDigest::of(&archive);
        bundle::store(&state, &id, &mut archive.as_slice())?;

        let request = |offset| {
            serde_json::to_vec(&Fetch::Bundle {
                bundle: id.clone(),
                offset,
            })
        };
        assert_eq!(serve(&state, &request(0)?)?, archive);
        assert_eq!(
            serve(&state, &request(len_u64(archive.len()))?)?,
            [] as [u8; 0]
        );
        assert!(serve(&state, &request(len_u64(archive.len()) + 1)?).is_err());
        Ok(())
    }
}
