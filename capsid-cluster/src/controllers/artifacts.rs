use std::{
    collections::BTreeSet,
    fmt::{self, Display, Formatter},
    fs::{self, File},
    sync::Arc,
    time::Duration,
};

use capsid_artifact::payload;
use capsid_authority::Authority;
use capsid_bundle as bundle;
use capsid_checkpoint::transfer as checkpoints;
use capsid_cluster_protocol::{CHUNK_BYTES, Route};
use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
    throttle::Every,
};
use capsid_dataset::{self as dataset, Key};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Identity;
use capsid_model::{
    BackupId, CheckpointId,
    checkpoint::{self, Export, Manifest},
    image::ObjectSpec,
    volume::backup::{self, Backup},
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use capsid_transfer::{Part, Retention};
use capsid_volume::backup as volume_backup;
use serde::{Deserialize, Serialize};
use tokio::{task, time};

use crate::{
    artifacts::{self, read_chunk, read_object_chunk},
    controllers::{ControllerConnections, controller_address},
};

const REPLICATE_INTERVAL: Duration = Duration::from_secs(2);

// A sweep reads the manifest of every dataset version.
const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Fetch {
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
}

pub(crate) fn serve(root: &StateRoot, fetch: Fetch) -> Result<Vec<u8>> {
    match fetch {
        Fetch::Image {
            image,
            object: Some(object),
            offset,
        } => read_object_chunk(root, &image, &object, offset),
        Fetch::Image {
            image,
            object: None,
            ..
        } => Ok(fs::read(root.image(&image).manifest())?),
        Fetch::Archive { archive, offset } => {
            Ok(read_chunk(File::open(root.artifact(&archive))?, offset)?)
        }
        Fetch::ArchiveSize { archive } => {
            let bytes = fs::metadata(root.artifact(&archive))?.len();
            Ok(serde_json::to_vec(&bytes)?)
        }
        Fetch::Bundle { bundle, offset } => bundle::read_chunk(root, &bundle, offset, CHUNK_BYTES),
        Fetch::Dataset {
            version,
            file,
            offset,
        } => dataset::read(root, &version, file.as_ref(), offset, CHUNK_BYTES),
        Fetch::Payload { payload } => Ok(fs::read(root.payload(&payload))?),
        Fetch::Checkpoint {
            checkpoint,
            part,
            offset,
        } => checkpoints::read(root, checkpoint, &part, offset),
        Fetch::Backup {
            backup,
            part,
            offset,
        } => volume_backup::read(root, backup, &part, offset),
    }
}

pub(crate) async fn run(
    root: StateRoot,
    authority: Authority,
    connections: Arc<ControllerConnections>,
) {
    let mut failure = Repeated::at(Level::Error);
    let mut swept = Every::new(SWEEP_INTERVAL);
    loop {
        let replicated = replicate(&root, &authority, &connections, swept.due()).await;
        failure.update(
            "controller artifacts",
            replicated.err().map(|error| error.report().to_string()),
        );
        time::sleep(REPLICATE_INTERVAL).await;
    }
}

async fn replicate(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    sweep: bool,
) -> Result<()> {
    let (missing, peers) = {
        let (root, authority) = (root.to_owned(), authority.clone());
        task::spawn_blocking(move || -> Result<_> {
            let store = ControllerStore::open(&authority)?;
            Ok((missing(&root, &store, sweep)?, store.peer_addresses()))
        })
        .await??
    };
    if missing.is_empty() || peers.is_empty() {
        return Ok(());
    }

    let identity = Identity::load(root)?;
    let peers: Vec<_> = peers
        .iter()
        .map(|address| Peer {
            root,
            connections,
            identity: &identity,
            address,
        })
        .collect();
    // One that no peer holds does not hold back the others.
    let mut unavailable = Vec::new();
    for missing in &missing {
        let Err(Unavailable { reports, last }) = fetch(&peers, missing).await else {
            continue;
        };
        // Every controller may have pruned an archive, as `commit` then says.
        if matches!(missing, Missing::Archive(_)) && last.is_not_found() {
            continue;
        }

        unavailable.push(format!("{missing} ({reports})"));
    }

    if !unavailable.is_empty() {
        return Err(Error::not_found(format!(
            "unavailable from every peer: {}",
            unavailable.join("; ")
        )));
    }
    Ok(())
}

// What the records name and this controller has no copy of. It also removes
// the copies of what the records no longer name.
fn missing(root: &StateRoot, store: &ControllerStore, sweep: bool) -> Result<Vec<Missing>> {
    let mut missing = Vec::new();
    for image in store.referenced_images()? {
        if !root.image(&image).manifest().try_exists()? {
            missing.push(Missing::Image(image));
        }
    }

    // The leader may have pruned an archive on purpose. A follower keeps a
    // copy, so that `commit` and `push` work once it leads.
    if !store.is_leader() {
        let archives: BTreeSet<_> = store
            .list_named_images()?
            .into_iter()
            .map(|named| named.preparation.request.archive)
            .collect();
        for archive in archives {
            if !root.artifact(&archive).try_exists()? {
                missing.push(Missing::Archive(archive));
            }
        }
    }

    // The leader's pruning sweeps its own bundles; this sweeps the copies a
    // follower kept of removed ones.
    let bundles = store.referenced_bundles()?;
    bundle::sweep(root, &bundles)?;
    for bundle in bundles {
        if !root.bundle(&bundle).try_exists()? {
            missing.push(Missing::Bundle(bundle));
        }
    }

    let versions = store
        .list_dataset_versions()?
        .into_iter()
        .map(|version| Key {
            project: version.project,
            manifest: version.manifest,
        })
        .collect();
    if sweep {
        dataset::sweep(root, &versions)?;
    }

    missing.extend(
        versions
            .into_iter()
            .filter(|key| !dataset::holds(root, key))
            .map(Missing::Dataset),
    );

    let payloads = store.call_files()?;
    payload::sweep(root, &payloads)?;
    for payload in payloads {
        if !root.payload(&payload).try_exists()? {
            missing.push(Missing::Payload(payload));
        }
    }

    // A worker exports a checkpoint to the leader; the others copy it, and
    // every controller drops its copy once it is removed.
    for record in store.list_checkpoints()? {
        let Some(Export::Ready) = record.export else {
            continue;
        };
        match (&record.state, record.manifest) {
            (checkpoint::State::Deleting | checkpoint::State::Deleted, _) => {
                checkpoints::discard(root, record.id)?;
            }
            (_, Some(manifest)) if !checkpoints::present(root, record.id) => {
                missing.push(Missing::Checkpoint(Box::new(manifest)));
            }
            _ => {}
        }
    }

    // A backup reaches one controller; the others copy it and drop the files
    // of removed ones.
    let backups = store.list_backups(None)?;
    volume_backup::sweep(root, &backups)?;
    missing.extend(
        backups
            .into_iter()
            .filter(|record| record.state == backup::State::Ready)
            .filter(|record| !volume_backup::present(root, record.id))
            .map(|record| Missing::Backup(Box::new(record))),
    );
    Ok(missing)
}

enum Missing {
    Image(ContentDigest),
    Archive(ContentDigest),
    Bundle(ContentDigest),
    Dataset(Key),
    Payload(ContentDigest),
    Checkpoint(Box<Manifest>),
    Backup(Box<Backup>),
}

impl Display for Missing {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Image(image) => write!(formatter, "image {image}"),
            Self::Archive(archive) => write!(formatter, "archive {archive}"),
            Self::Bundle(bundle) => write!(formatter, "bundle {bundle}"),
            Self::Dataset(version) => write!(formatter, "dataset version {}", version.manifest),
            Self::Payload(payload) => write!(formatter, "content {payload} of a call"),
            Self::Checkpoint(manifest) => write!(formatter, "checkpoint {}", manifest.id),
            Self::Backup(record) => write!(formatter, "backup {}", record.id),
        }
    }
}

// What every peer answered when none had an artifact.
struct Unavailable {
    reports: String,

    last: Box<Error>,
}

// Tries each peer in turn until one succeeds; there is at least one.
async fn fetch(peers: &[Peer<'_>], missing: &Missing) -> Result<(), Unavailable> {
    let mut reports = Vec::new();
    let mut last = None;
    for peer in peers {
        match peer.fetch(missing).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                reports.push(format!("{}: {}", peer.address, error.report()));
                last = Some(error);
            }
        }
    }
    Err(Unavailable {
        reports: reports.join("; "),
        last: Box::new(last.unwrap_or_else(|| Error::not_found("no controller peer is known"))),
    })
}

struct Peer<'a> {
    root: &'a StateRoot,

    connections: &'a ControllerConnections,

    identity: &'a Identity,

    address: &'a str,
}

impl Peer<'_> {
    async fn request(&self, fetch: Fetch) -> Result<Vec<u8>> {
        let address = controller_address(self.address)?;
        self.connections
            .request(self.identity, address, Route::ControllerArtifact, &fetch)
            .await
    }

    async fn fetch(&self, missing: &Missing) -> Result<()> {
        match missing {
            Missing::Image(image) => self.fetch_image(image).await,
            Missing::Archive(archive) => self.fetch_archive(archive).await,
            Missing::Bundle(id) => {
                artifacts::fetch_bundle(self.root, id, |offset| {
                    self.request(Fetch::Bundle {
                        bundle: id.clone(),
                        offset,
                    })
                })
                .await
            }
            Missing::Dataset(version) => {
                dataset::fetch(self.root, version, |file, offset| {
                    self.request(Fetch::Dataset {
                        version: version.clone(),
                        file,
                        offset,
                    })
                })
                .await
            }
            Missing::Payload(digest) => {
                let payload = digest.clone();
                let data = self.request(Fetch::Payload { payload }).await?;
                payload::receive(self.root, digest, &data)
            }
            Missing::Checkpoint(manifest) => {
                let request = |part, offset| {
                    self.request(Fetch::Checkpoint {
                        checkpoint: manifest.id,
                        part,
                        offset,
                    })
                };
                checkpoints::fetch(
                    self.root,
                    manifest.id,
                    Some(manifest),
                    Retention::Keep,
                    request,
                )
                .await
            }
            Missing::Backup(record) => {
                volume_backup::fetch(self.root, record, |part, offset| {
                    self.request(Fetch::Backup {
                        backup: record.id,
                        part,
                        offset,
                    })
                })
                .await
            }
        }
    }

    async fn fetch_image(&self, image: &ContentDigest) -> Result<()> {
        let request = |object, offset| {
            self.request(Fetch::Image {
                image: image.clone(),
                object,
                offset,
            })
        };
        let manifest = request(None, 0).await?;
        artifacts::fetch_image(self.root, image, &manifest, |object, offset| {
            request(Some(object.clone()), offset)
        })
        .await
    }

    async fn fetch_archive(&self, archive: &ContentDigest) -> Result<()> {
        let size = Fetch::ArchiveSize {
            archive: archive.clone(),
        };
        let object = ObjectSpec {
            digest: archive.clone(),
            bytes: serde_json::from_slice(&self.request(size).await?)?,
        };
        artifacts::fetch_archive(self.root, &object, |offset| {
            self.request(Fetch::Archive {
                archive: archive.clone(),
                offset,
            })
        })
        .await
    }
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

        let read = |offset| {
            let bundle = id.clone();
            serve(&state, Fetch::Bundle { bundle, offset })
        };
        assert_eq!(read(0)?, archive);
        assert_eq!(read(len_u64(archive.len()))?, [] as [u8; 0]);
        assert!(read(len_u64(archive.len()) + 1).is_err());
        Ok(())
    }
}
