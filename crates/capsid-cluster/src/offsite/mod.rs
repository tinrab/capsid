mod blobs;
mod carriers;
mod files;
mod refill;
pub(crate) mod source;
mod wire;
mod worker;

use std::{
    fs,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_core::{
    ErrorReport as _, diagnostic,
    diagnostic::{Level, Repeated},
    len_u64,
};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{HOST_RECORD, StateRoot, secret::Keyring};
use capsid_identity::Identity;
use capsid_model::{
    ClusterId,
    offsite::{Backup, BackupName, Location},
    time::UnixMillis,
};
use capsid_offsite::{Bucket, File, Files, Repository, Space, Uploads, backups};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, NamedBlob, OffsiteAccess, OffsitePlan};
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use tempfile::NamedTempFile;
use tokio::{task, time};
pub(crate) use worker::serve;

use crate::{
    controllers::SnapshotSource,
    offsite::{carriers::Carriers, files::named},
};

const POLL_INTERVAL: Duration = Duration::from_secs(2);

// How often the leader lists what the bucket has, sends again what it lost, tries
// some of it, and deletes what no backup needs.
const CHECK_INTERVAL: Duration = Duration::from_hours(24);

// Files that are read and sent at once.
const CONCURRENT_FILES: usize = 4;

// Files that a check reads back.
const SAMPLED_FILES: usize = 16;

const MAX_LACKS: usize = 20;

pub fn repository(access: OffsiteAccess) -> Result<Repository> {
    let bucket = Bucket::create(&access.location, &access.credentials)?;
    Ok(Repository::new(bucket, access.key))
}

// What the leader remembers between two backups to the same bucket.
struct Known {
    location: Location,

    uploads: Uploads,

    // The files of the newest backup.
    files: Files,

    checked: Instant,
}

// Makes the backups that are due while this controller leads.
pub(crate) async fn run(
    root: StateRoot,
    authority: Authority,
    keyring: Keyring,
    broker: Arc<Broker>,
) {
    let refilled = refill::run(authority.clone(), keyring.clone(), Arc::clone(&broker));
    tokio::join!(back_up(root, authority, keyring, broker), refilled);
}

async fn back_up(root: StateRoot, authority: Authority, keyring: Keyring, broker: Arc<Broker>) {
    let mut known = None;
    let mut failure = Repeated::at(Level::Error);
    loop {
        let made = pass(&root, &authority, &keyring, &broker, &mut known).await;
        failure.update(
            "backup of the cluster",
            made.err().map(|error| error.report().to_string()),
        );
        time::sleep(POLL_INTERVAL).await;
    }
}

async fn with_store<T: Send + 'static>(
    authority: &Authority,
    run: impl FnOnce(&mut ControllerStore) -> Result<T> + Send + 'static,
) -> Result<T> {
    let authority = authority.clone();
    task::spawn_blocking(move || run(&mut ControllerStore::open(&authority)?)).await?
}

async fn pass(
    root: &StateRoot,
    authority: &Authority,
    keyring: &Keyring,
    broker: &Arc<Broker>,
    known: &mut Option<Known>,
) -> Result<()> {
    if !authority.leadership().is_leader() {
        *known = None;
        return Ok(());
    }

    let now = fault::wall_clock(root);
    let plan = {
        let keyring = keyring.clone();
        with_store(authority, move |store| {
            Ok(store.plan_offsite(&keyring, now)?)
        })
        .await?
    };
    let Some(plan) = plan else {
        return Ok(());
    };
    let location = plan.access.location.clone();
    let job = Job {
        root,
        authority,
        keyring,
        broker,
        now,
    };
    let made = job.make(plan, known).await;
    if made.is_err() {
        // What the bucket has may differ from what was sent.
        *known = None;
    }

    let outcome = match &made {
        Ok(backup) => Ok(backup.clone()),
        Err(error) => Err(reason::of(error)),
    };
    let recorded = with_store(authority, move |store| {
        Ok(store.record_offsite(&location, outcome, now, UnixMillis::now().max(now))?)
    })
    .await;
    made?;
    recorded
}

struct Job<'a> {
    root: &'a StateRoot,

    authority: &'a Authority,

    keyring: &'a Keyring,

    broker: &'a Arc<Broker>,

    now: UnixMillis,
}

impl Job<'_> {
    async fn make(&self, plan: OffsitePlan, known: &mut Option<Known>) -> Result<Backup> {
        let cluster = Identity::load(self.root)?.info.id;
        let location = plan.access.location.clone();
        let repository = repository(plan.access)?;
        repository.claim(cluster, self.authority.era()).await?;
        known.take_if(|known| {
            known.location != location || known.checked.elapsed() >= CHECK_INTERVAL
        });
        let check = known.is_none();
        let known = match known {
            Some(known) => known,
            None => known.insert(self.learn(&repository, location).await?),
        };
        known.uploads.reset();

        let backup = self.send(&repository, cluster, known).await?;
        if check {
            self.check(&repository, known).await?;
            let pruned = repository
                .prune(&known.uploads, plan.keep, plan.keep_days, self.now)
                .await?;
            if pruned.refused {
                diagnostic::info!("the bucket keeps old backups: it refuses to delete them");
            }
        }
        Ok(backup)
    }

    async fn learn(&self, repository: &Repository, location: Location) -> Result<Known> {
        let uploads = Uploads::new(repository.pieces().await?.into_keys());
        let files = match backups(repository.bucket()).await?.pop() {
            Some(newest) => repository.files(&repository.index(newest).await?).await?,
            None => Files::default(),
        };
        Ok(Known {
            location,
            uploads,
            files,
            checked: Instant::now(),
        })
    }

    async fn send(
        &self,
        repository: &Repository,
        cluster: ClusterId,
        known: &mut Known,
    ) -> Result<Backup> {
        // Files are listed after the snapshot, so that it names none that the
        // backup doesn't know of.
        let (snapshot, named) = {
            let (root, keyring) = (self.root.clone(), self.keyring.clone());
            with_store(self.authority, move |store| {
                let mut snapshot = NamedTempFile::new_in(&*root)?;
                SnapshotSource::create(&root, store, &keyring)?.write(snapshot.as_file_mut())?;
                Ok((snapshot, named(&root, store)?))
            })
            .await?
        };
        let (uploads, before) = (&known.uploads, &known.files);
        let sending = named.into_iter().map(async |named| {
            let there = before
                .get(named.space, &named.digest)
                .filter(|file| repository.has(uploads, file));
            let file = match there {
                Some(file) => Some(file.clone()),
                None => {
                    repository
                        .send_file(uploads, named.space, &named.digest, &named.path)
                        .await?
                }
            };
            Ok::<_, Error>((named.owner, file))
        });
        let mut sent: Vec<(String, Option<File>)> = stream::iter(sending)
            .buffer_unordered(CONCURRENT_FILES)
            .try_collect()
            .await?;
        sent.extend(self.send_blobs(repository, known).await?);
        let mut files = Files::default();
        let mut missing = 0;
        let mut lacks = Vec::new();
        for (owner, file) in sent {
            if let Some(file) = file {
                files.insert(file);
                continue;
            }

            missing += 1;
            if lacks.len() < MAX_LACKS && !lacks.contains(&owner) {
                lacks.push(owner);
            }
        }

        let backup = Backup {
            name: BackupName::new(self.authority.era(), self.now),
            files: len_u64(files.len()),
            bytes: files.iter().map(|file| file.bytes).sum(),
            sent_bytes: 0,
            missing,
            lacks,
        };
        let host = fs::read(HOST_RECORD)
            .ok()
            .and_then(|record| serde_json::from_slice(&record).ok());
        let backup = repository
            .publish(uploads, cluster, backup, snapshot.path(), &files, host)
            .await?;
        known.files = files;
        Ok(backup)
    }

    // The workers send what the bucket lacks of the objects of buckets.
    async fn send_blobs(
        &self,
        repository: &Repository,
        known: &Known,
    ) -> Result<Vec<(String, Option<File>)>> {
        let named = with_store(self.authority, |store| Ok(store.named_blobs()?)).await?;
        let owner = |named: &NamedBlob| format!("object {}", named.object);
        let mut sent = Vec::new();
        let mut lacking = Vec::new();
        for named in named {
            let there = known
                .files
                .get(Space::Project(named.blob.project), &named.blob.digest)
                .filter(|file| repository.has(&known.uploads, file));
            match there {
                Some(file) => sent.push((owner(&named), Some(file.clone()))),
                None => lacking.push(named),
            }
        }

        let lacking = with_store(self.authority, |store| {
            lacking
                .into_iter()
                .map(|named| Ok((store.live_blob_holders(&named.blob)?, named)))
                .collect::<Result<Vec<_>>>()
        })
        .await?;
        let carriers = &Carriers::new(Arc::clone(self.broker), repository);
        let sending = lacking.into_iter().map(async |(holders, named)| {
            let uploads = &known.uploads;
            let file = blobs::send(carriers, repository, uploads, &named.blob, &holders).await;
            (owner(&named), file)
        });
        sent.extend(
            stream::iter(sending)
                .buffer_unordered(CONCURRENT_FILES)
                .collect::<Vec<_>>()
                .await,
        );
        Ok(sent)
    }

    // Reads some files back, and has those that are damaged sent again with the
    // next backup.
    async fn check(&self, repository: &Repository, known: &Known) -> Result<()> {
        // The order of a new map is another one each time.
        for file in known.files.iter().take(SAMPLED_FILES) {
            if let Err(error) = repository.sample(file).await {
                diagnostic::error!(
                    "{} in the bucket is sent again: {}",
                    file.digest,
                    error.report()
                );
                repository.forget(&known.uploads, file);
            }
        }
        Ok(())
    }
}
