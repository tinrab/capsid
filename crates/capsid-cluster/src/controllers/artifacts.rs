use std::{collections::BTreeSet, fmt, fs, sync::Arc, time::Duration};

use capsid_artifact::{ImageBlobs, payload, sweep_imports, unheld};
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
    BackupId, CheckpointId, ProjectId,
    checkpoint::{self, Export, Manifest},
    image::{Image, ObjectSpec},
};
use capsid_protocol::ContentDigest;
use capsid_store::ControllerStore;
use capsid_transfer::{Part, Retention};
use capsid_volume::backup as volume_backup;
use serde::{Deserialize, Serialize};
use tokio::{task, time};

use crate::{
    artifacts,
    controllers::{ControllerConnections, controller_address},
};

const REPLICATE_INTERVAL: Duration = Duration::from_secs(2);

// A sweep reads the manifest of every dataset version.
const SWEEP_INTERVAL: Duration = Duration::from_hours(1);

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Fetch {
    ImageBlob {
        blob: ContentDigest,
        offset: u64,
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
    // A piece of a backup's manifest, or of a file.
    Backup {
        project: ProjectId,
        manifest: ContentDigest,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file: Option<ContentDigest>,
        offset: u64,
    },
}

pub(crate) fn serve(root: &StateRoot, fetch: Fetch) -> Result<Vec<u8>> {
    match fetch {
        Fetch::ImageBlob { blob, offset } => ImageBlobs::of(root).read(&blob, offset, CHUNK_BYTES),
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
            project,
            manifest,
            file,
            offset,
        } => {
            volume_backup::stored(root, project).read(&manifest, file.as_ref(), offset, CHUNK_BYTES)
        }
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
    let mut unheld = BTreeSet::new();
    let mut failures = Vec::new();
    for missing in &missing {
        if let Err(reports) = fetch(&peers, missing).await {
            unheld.extend(missing.digest().cloned());
            failures.push(if reports.is_empty() {
                missing.to_string()
            } else {
                format!("{missing} ({})", reports.join("; "))
            });
        }
    }

    task::block_in_place(|| unheld::note(root, &unheld))?;
    if !failures.is_empty() {
        return Err(Error::not_found(format!(
            "no other controller has {}",
            failures.join("; ")
        )));
    }
    Ok(())
}

// What the records name and this controller has no copy of. It also removes
// the copies of what the records no longer name.
fn missing(root: &StateRoot, store: &ControllerStore, sweep: bool) -> Result<Vec<Missing>> {
    let held = store.held_since()?.is_some();
    let sweep = sweep && !held;
    let mut missing = Vec::new();
    let blobs = ImageBlobs::of(root);
    let images = store.list_image_records()?;
    if sweep {
        let named = images.iter().flat_map(Image::blobs);
        blobs.sweep(&named.map(|blob| blob.digest).collect())?;
        sweep_imports(root)?;
    }

    let lacking = images
        .iter()
        .flat_map(|image| blobs.pieces().missing(image));
    missing.extend(lacking.map(Missing::ImageBlob));

    // The leader's pruning sweeps its own bundles; this sweeps the copies a
    // follower kept of removed ones.
    let bundles = store.referenced_bundles()?;
    if !held {
        bundle::sweep(root, &bundles)?;
    }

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
    if !held {
        payload::sweep(root, &payloads)?;
    }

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

    // A backup reaches one controller, and the others copy it.
    let backups = store.list_backups(None)?;
    if sweep {
        volume_backup::sweep(root, &backups)?;
    }

    for backup in backups {
        if let Some(content) = backup.content
            && !volume_backup::stored(root, backup.project).holds(&content.manifest)
        {
            missing.push(Missing::Backup {
                id: backup.id,
                project: backup.project,
                manifest: content.manifest,
            });
        }
    }
    Ok(missing)
}

enum Missing {
    ImageBlob(ObjectSpec),
    Bundle(ContentDigest),
    Dataset(Key),
    Payload(ContentDigest),
    Checkpoint(Box<Manifest>),
    Backup {
        id: BackupId,
        project: ProjectId,
        manifest: ContentDigest,
    },
}

impl Missing {
    fn digest(&self) -> Option<&ContentDigest> {
        match self {
            Self::ImageBlob(blob) => Some(&blob.digest),
            Self::Bundle(digest) | Self::Payload(digest) => Some(digest),
            Self::Dataset(version) => Some(&version.manifest),
            Self::Checkpoint(_) => None,
            Self::Backup { manifest, .. } => Some(manifest),
        }
    }
}

impl fmt::Display for Missing {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ImageBlob(blob) => write!(formatter, "blob {} of an image", blob.digest),
            Self::Bundle(bundle) => write!(formatter, "bundle {bundle}"),
            Self::Dataset(version) => write!(formatter, "dataset version {}", version.manifest),
            Self::Payload(payload) => write!(formatter, "content {payload} of a call"),
            Self::Checkpoint(manifest) => write!(formatter, "checkpoint {}", manifest.id),
            Self::Backup { id, .. } => write!(formatter, "backup {id}"),
        }
    }
}

// Tries each peer in turn until one succeeds, and otherwise returns what they
// all answered.
async fn fetch(peers: &[Peer<'_>], missing: &Missing) -> Result<(), Vec<String>> {
    let mut reports = Vec::new();
    for peer in peers {
        match peer.fetch(missing).await {
            Ok(()) => return Ok(()),
            Err(error) => reports.push(format!("{}: {}", peer.address, error.report())),
        }
    }
    Err(reports)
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
            Missing::ImageBlob(blob) => {
                let blobs = ImageBlobs::of(self.root);
                artifacts::fetch_blob(blobs.pieces(), blob, |offset| {
                    self.request(Fetch::ImageBlob {
                        blob: blob.digest.clone(),
                        offset,
                    })
                })
                .await
            }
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
            Missing::Backup {
                project, manifest, ..
            } => {
                volume_backup::stored(self.root, *project)
                    .fetch(manifest, |file, offset| {
                        self.request(Fetch::Backup {
                            project: *project,
                            manifest: manifest.clone(),
                            file,
                            offset,
                        })
                    })
                    .await
            }
        }
    }
}
