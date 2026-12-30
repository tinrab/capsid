use std::{
    fs,
    sync::Arc,
    time::{Duration, Instant},
};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_core::{Category, ErrorReport as _, diagnostic, len_u64};
use capsid_error::{Error, Result};
use capsid_host::{HOST_RECORD, StateRoot, secret::Keyring};
use capsid_identity::Identity;
use capsid_model::{
    ClusterId,
    offsite::{Backup, BackupName, Location},
    time::UnixMillis,
};
use capsid_offsite::{Draft, File, Files, Repository, Space, Uploads, backups};
use capsid_protocol::ContentDigest;
use capsid_store::OffsitePlan;
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use tempfile::NamedTempFile;

use crate::{
    controllers::SnapshotSource,
    offsite::{
        CONCURRENT_FILES, blobs,
        carriers::Carriers,
        catalog::Catalog,
        files::{Named, named},
        ledgers, repository,
        shards::{self, ShardCopies},
        with_store,
    },
};

// How often the leader lists what the bucket has, sends again what it lost, tries
// some of it, and deletes what no backup needs.
const CHECK_INTERVAL: Duration = Duration::from_hours(24);

// Files that a check reads back.
const SAMPLED_FILES: usize = 16;

const MAX_LACKS: usize = 20;

// What the leader remembers between two backups to the same bucket.
pub(crate) struct Known {
    location: Location,

    pub(crate) uploads: Uploads,

    // The files of the backup before.
    files: Files,

    pub(crate) catalog: Catalog,

    pub(crate) shards: ShardCopies,

    checked: Instant,
}

// One backup to the bucket of the cluster.
pub(crate) struct Job<'a> {
    pub(crate) root: &'a StateRoot,

    pub(crate) authority: &'a Authority,

    pub(crate) keyring: &'a Keyring,

    pub(crate) broker: &'a Arc<Broker>,

    pub(crate) now: UnixMillis,
}

// What it takes to send what only the workers have.
pub(crate) struct Sending<'a> {
    pub(crate) authority: &'a Authority,

    pub(crate) broker: &'a Arc<Broker>,

    pub(crate) repository: &'a Repository,

    pub(crate) carriers: Carriers,

    pub(crate) known: &'a Known,
}

impl Sending<'_> {
    // A file of the backup before, if the bucket still has all of it.
    pub(crate) fn there(&self, space: Space, digest: &ContentDigest) -> Option<File> {
        let Known { files, uploads, .. } = self.known;
        files
            .get(space, digest)
            .filter(|file| self.repository.has(uploads, file))
            .cloned()
    }
}

// What a backup has, and what it lacks or has only as it was before.
#[derive(Default)]
pub(crate) struct Sent {
    files: Files,

    missing: u64,

    lacks: Vec<String>,
}

impl Sent {
    pub(crate) fn add(&mut self, owner: String, file: Option<File>) {
        match file {
            Some(file) => self.files.insert(file),
            None => self.lack(owner),
        }
    }

    pub(crate) fn extend(&mut self, files: impl IntoIterator<Item = File>) {
        for file in files {
            self.files.insert(file);
        }
    }

    pub(crate) fn lack(&mut self, owner: String) {
        self.missing += 1;
        if self.lacks.len() < MAX_LACKS && !self.lacks.contains(&owner) {
            self.lacks.push(owner);
        }
    }
}

impl Job<'_> {
    pub(crate) async fn make(
        &self,
        plan: OffsitePlan,
        known: &mut Option<Known>,
    ) -> Result<Backup> {
        let OffsitePlan {
            access,
            keep,
            keep_days,
            base,
        } = plan;
        let cluster = Identity::load(self.root)?.info.id;
        let location = access.location.clone();
        let repository = repository(access)?;
        repository.claim(cluster, self.authority.era()).await?;
        known.take_if(|known| {
            known.location != location || known.checked.elapsed() >= CHECK_INTERVAL
        });
        let check = known.is_none();
        let known = match known {
            Some(known) => known,
            None => known.insert(learn(&repository, location, base).await?),
        };
        known.uploads.reset();

        let backup = self.send(&repository, cluster, known).await?;
        if check {
            // What the cluster was restored from is needed until this backup is
            // recorded, however old it is.
            let needed: Vec<BackupName> = base.into_iter().chain([backup.name]).collect();
            let tidied = self
                .tidy(&repository, known, keep, keep_days, &needed)
                .await;
            // The backup is complete all the same, and the next check tries again.
            if let Err(error) = tidied {
                diagnostic::error!(
                    "the bucket of the backups could not be checked: {}",
                    error.report()
                );
            }
        }
        Ok(backup)
    }

    // Reads some files back, and has those that are damaged sent again with the
    // next backup. Then deletes what no backup needs.
    async fn tidy(
        &self,
        repository: &Repository,
        known: &Known,
        keep: u16,
        keep_days: u16,
        needed: &[BackupName],
    ) -> Result<()> {
        // The order of a new map is another one each time.
        for file in known.files.iter().take(SAMPLED_FILES) {
            match repository.sample(file).await {
                Err(error) if damaged(error.category()) => {
                    diagnostic::error!(
                        "{} in the bucket is sent again: {}",
                        file.digest,
                        error.report()
                    );
                    repository.forget(&known.uploads, file);
                }
                sampled => sampled?,
            }
        }

        let deletes = repository
            .prune(&known.uploads, keep, keep_days, needed, self.now)
            .await?;
        if !deletes {
            diagnostic::info!("the bucket keeps old backups: it refuses to delete them");
        }
        Ok(())
    }

    async fn send(
        &self,
        repository: &Repository,
        cluster: ClusterId,
        known: &mut Known,
    ) -> Result<Backup> {
        let sending = Sending {
            authority: self.authority,
            broker: self.broker,
            repository,
            carriers: Carriers::new(Arc::clone(self.broker), repository),
            known,
        };
        let mut sent = Sent::default();
        let mut catalog = Catalog::default();
        // Before the snapshot, which then names the objects that a ledger's own
        // snapshots name, and whose generations no durable object is ahead of.
        ledgers::send(&sending, &mut sent, &mut catalog).await?;
        let shards = shards::send(&sending, &mut sent, &mut catalog).await?;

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
        send_files(&sending, &mut sent, named).await?;
        // That can take longer than a relay keeps a silent channel.
        sending.carriers.close_idle();
        blobs::send(&sending, &mut sent).await?;

        let listed = repository
            .send_bytes(
                &known.uploads,
                Space::Cluster,
                &serde_json::to_vec(&catalog)?,
            )
            .await?;
        let digest = listed.digest.clone();
        sent.extend([listed]);
        let Sent {
            files,
            missing,
            lacks,
        } = sent;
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
        let draft = Draft {
            cluster,
            backup,
            catalog: digest,
            host,
        };
        let backup = repository
            .publish(&known.uploads, draft, snapshot.path(), &files)
            .await?;
        known.files = files;
        known.catalog = catalog;
        known.shards = shards;
        Ok(backup)
    }
}

// Whether something in the bucket is gone or isn't what was sent, rather than
// out of reach.
fn damaged(category: Category) -> bool {
    matches!(category, Category::NotFound | Category::Internal)
}

async fn learn(
    repository: &Repository,
    location: Location,
    base: Option<BackupName>,
) -> Result<Known> {
    let mut known = Known {
        location,
        uploads: Uploads::new(repository.pieces().await?.into_keys()),
        files: Files::default(),
        catalog: Catalog::default(),
        shards: ShardCopies::new(),
        checked: Instant::now(),
    };
    let there = backups(repository.bucket()).await?;
    let Some(base) = base.filter(|base| there.contains(base)) else {
        return Ok(known);
    };
    match contents(repository, base).await {
        Ok((files, catalog, shards)) => {
            known.files = files;
            known.catalog = catalog;
            known.shards = shards;
        }
        // Whatever is damaged is there by its name, so all of it is sent again.
        Err(error) if damaged(error.category()) => {
            diagnostic::error!(
                "backup {base} is damaged, so the next one starts anew: {}",
                error.report()
            );
            known.uploads = Uploads::default();
        }
        Err(error) => return Err(error),
    }
    Ok(known)
}

async fn contents(
    repository: &Repository,
    backup: BackupName,
) -> Result<(Files, Catalog, ShardCopies)> {
    let index = repository.index(backup).await?;
    let files = repository.files(&index).await?;
    let catalog = Catalog::fetch(repository, &index, &files).await?;
    let shards = shards::fetch(repository, &files, &catalog).await?;
    Ok((files, catalog, shards))
}

// Sends the files that the controllers have.
async fn send_files(sending: &Sending<'_>, sent: &mut Sent, named: Vec<Named>) -> Result<()> {
    let files = named.into_iter().map(async |named| {
        let mut file = sending.there(named.space, &named.digest);
        if file.is_none() {
            file = sending
                .repository
                .send_file(
                    &sending.known.uploads,
                    named.space,
                    &named.digest,
                    &named.path,
                )
                .await?;
        }
        Ok::<_, Error>((named.owner, file))
    });
    let files: Vec<(String, Option<File>)> = stream::iter(files)
        .buffer_unordered(CONCURRENT_FILES)
        .try_collect()
        .await?;
    for (owner, file) in files {
        sent.add(owner, file);
    }
    Ok(())
}
