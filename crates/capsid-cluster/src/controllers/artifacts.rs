use std::{fmt, fs, sync::Arc, time::Duration};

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
use capsid_host::{StateRoot, secret::Keyring};
use capsid_identity::Identity;
use capsid_model::{
    BackupId, CheckpointId, ProjectId,
    checkpoint::{self, Export, Manifest},
    image::{Image, ObjectSpec},
    offsite::{BackupName, Location},
};
use capsid_offsite::{Reader, Space};
use capsid_protocol::ContentDigest;
use capsid_store::{ControllerStore, OffsiteAccess};
use capsid_transfer::{Part, Retention};
use capsid_volume::backup as volume_backup;
use serde::{Deserialize, Serialize};
use tokio::{task, time};

use crate::{
    artifacts,
    controllers::{ControllerConnections, controller_address},
    offsite::repository,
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
    keyring: Keyring,
    connections: Arc<ControllerConnections>,
) {
    let replication = Replication {
        root,
        authority,
        keyring,
        connections,
    };
    let mut failure = Repeated::at(Level::Error);
    let mut swept = Every::new(SWEEP_INTERVAL);
    let mut opened = None;
    loop {
        let replicated = replication.pass(swept.due(), &mut opened).await;
        failure.update(
            "controller artifacts",
            replicated.err().map(|error| error.report().to_string()),
        );
        time::sleep(REPLICATE_INTERVAL).await;
    }
}

struct Replication {
    root: StateRoot,

    authority: Authority,

    keyring: Keyring,

    connections: Arc<ControllerConnections>,
}

// A file that couldn't be fetched, with what each source answered.
type Failed = (Missing, Vec<String>);

// A backup in a bucket whose list of files this controller has read.
struct Opened {
    location: Location,

    backup: BackupName,

    reader: Reader,
}

impl Replication {
    async fn pass(&self, sweep: bool, opened: &mut Option<Opened>) -> Result<()> {
        let (missing, peers, backup) = {
            let (root, authority) = (self.root.clone(), self.authority.clone());
            let keyring = self.keyring.clone();
            task::spawn_blocking(move || -> Result<_> {
                let store = ControllerStore::open(&authority)?;
                let missing = missing(&root, &store, sweep)?;
                Ok((
                    missing,
                    store.peer_addresses(),
                    store.offsite_source(&keyring)?,
                ))
            })
            .await??
        };
        let identity = Identity::load(&self.root)?;
        let peers: Vec<_> = peers
            .iter()
            .map(|address| Source::Controller {
                connections: &self.connections,
                identity: &identity,
                address,
            })
            .collect();
        // One that no controller has does not hold back the others.
        let mut left = Vec::new();
        for missing in missing {
            if let Err(reports) = fetch(&self.root, &peers, &missing).await {
                left.push((missing, reports));
            }
        }

        if let Some((access, backup)) = backup
            && !left.is_empty()
        {
            left = self
                .fetch_from_bucket(open(opened, access, backup).await?, left)
                .await;
        }

        let nowhere = left
            .iter()
            .filter(|(missing, _)| {
                !opened
                    .as_ref()
                    .is_some_and(|opened| missing.is_in(&opened.reader))
            })
            .filter_map(|(missing, _)| missing.digest().cloned())
            .collect();
        task::block_in_place(|| unheld::note(&self.root, &nowhere))?;
        if left.is_empty() {
            *opened = None;
            return Ok(());
        }

        let failures: Vec<_> = left
            .iter()
            .map(|(missing, reports)| {
                if reports.is_empty() {
                    missing.to_string()
                } else {
                    format!("{missing} ({})", reports.join("; "))
                }
            })
            .collect();
        Err(Error::not_found(format!(
            "nothing else has {}",
            failures.join("; ")
        )))
    }

    // Returns what the bucket doesn't give either, with what everybody answered.
    async fn fetch_from_bucket(&self, reader: &Reader, left: Vec<Failed>) -> Vec<Failed> {
        let mut failed = Vec::new();
        for (missing, mut reports) in left {
            if let Err(report) = fetch(&self.root, &[Source::Bucket(reader)], &missing).await {
                reports.extend(report);
                failed.push((missing, reports));
            }
        }
        failed
    }
}

async fn open(
    opened: &mut Option<Opened>,
    access: OffsiteAccess,
    backup: BackupName,
) -> Result<&Reader> {
    opened.take_if(|opened| opened.backup != backup || opened.location != access.location);
    if let Some(opened) = opened {
        return Ok(&opened.reader);
    }

    let location = access.location.clone();
    let repository = repository(access)?;
    let files = repository.files(&repository.index(backup).await?).await?;
    let opened = opened.insert(Opened {
        location,
        backup,
        reader: Reader::new(repository, files),
    });
    Ok(&opened.reader)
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

    fn is_in(&self, reader: &Reader) -> bool {
        match self {
            Self::ImageBlob(blob) => reader.has(Space::Cluster, &blob.digest),
            Self::Bundle(bundle) => reader.has(Space::Cluster, bundle),
            Self::Dataset(version) => {
                reader.has(Space::Project(version.project), &version.manifest)
            }
            Self::Backup {
                project, manifest, ..
            } => reader.has(Space::Project(*project), manifest),
            Self::Payload(_) | Self::Checkpoint(_) => false,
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

// Tries each source in turn until one succeeds, and otherwise returns what they
// all answered.
async fn fetch(
    root: &StateRoot,
    sources: &[Source<'_>],
    missing: &Missing,
) -> Result<(), Vec<String>> {
    let mut reports = Vec::new();
    for source in sources {
        match source.fetch(root, missing).await {
            Ok(()) => return Ok(()),
            Err(error) => reports.push(format!("{source}: {}", error.report())),
        }
    }
    Err(reports)
}

// What may have a file that this controller lacks.
enum Source<'a> {
    Controller {
        connections: &'a ControllerConnections,

        identity: &'a Identity,

        address: &'a str,
    },
    Bucket(&'a Reader),
}

impl fmt::Display for Source<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Controller { address, .. } => formatter.write_str(address),
            Self::Bucket(_) => formatter.write_str("the bucket"),
        }
    }
}

impl Source<'_> {
    async fn request(&self, fetch: Fetch) -> Result<Vec<u8>> {
        match self {
            Self::Controller {
                connections,
                identity,
                address,
            } => {
                let address = controller_address(address)?;
                connections
                    .request(identity, address, Route::ControllerArtifact, &fetch)
                    .await
            }
            Self::Bucket(reader) => {
                let (space, digest, offset) = in_bucket(fetch)?;
                Ok(reader.read(space, &digest, offset, CHUNK_BYTES).await?)
            }
        }
    }

    async fn fetch(&self, root: &StateRoot, missing: &Missing) -> Result<()> {
        match missing {
            Missing::ImageBlob(blob) => {
                let blobs = ImageBlobs::of(root);
                artifacts::fetch_blob(blobs.pieces(), blob, |offset| {
                    self.request(Fetch::ImageBlob {
                        blob: blob.digest.clone(),
                        offset,
                    })
                })
                .await
            }
            Missing::Bundle(id) => {
                artifacts::fetch_bundle(root, id, |offset| {
                    self.request(Fetch::Bundle {
                        bundle: id.clone(),
                        offset,
                    })
                })
                .await
            }
            Missing::Dataset(version) => {
                dataset::fetch(root, version, |file, offset| {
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
                payload::receive(root, digest, &data)
            }
            Missing::Checkpoint(manifest) => {
                let request = |part, offset| {
                    self.request(Fetch::Checkpoint {
                        checkpoint: manifest.id,
                        part,
                        offset,
                    })
                };
                checkpoints::fetch(root, manifest.id, Some(manifest), Retention::Keep, request)
                    .await
            }
            Missing::Backup {
                project, manifest, ..
            } => {
                volume_backup::stored(root, *project)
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

// Where a backup in a bucket has the file that a request is for.
fn in_bucket(fetch: Fetch) -> Result<(Space, ContentDigest, u64)> {
    match fetch {
        Fetch::ImageBlob { blob, offset } => Ok((Space::Cluster, blob, offset)),
        Fetch::Bundle { bundle, offset } => Ok((Space::Cluster, bundle, offset)),
        Fetch::Dataset {
            version,
            file,
            offset,
        } => Ok((
            Space::Project(version.project),
            file.unwrap_or(version.manifest),
            offset,
        )),
        Fetch::Backup {
            project,
            manifest,
            file,
            offset,
        } => Ok((Space::Project(project), file.unwrap_or(manifest), offset)),
        Fetch::Payload { .. } | Fetch::Checkpoint { .. } => Err(Error::not_found(
            "backups in a bucket have no checkpoints and no contents of calls",
        )),
    }
}
