use std::{sync::Arc, time::Duration};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_core::{
    ErrorReport as _, diagnostic,
    diagnostic::{Level, Repeated},
};
use capsid_error::{Error, Result};
use capsid_host::secret::Keyring;
use capsid_model::{
    bucket::HeldBlob,
    durable::{DurableClass, Shard},
    ledger,
    offsite::BackupName,
};
use capsid_offsite::{File, Reader, Space};
use capsid_protocol::ContentDigest;
use capsid_store::OffsiteAccess;
use futures_util::{StreamExt as _, stream};
use tokio::time;

use crate::offsite::{
    CONCURRENT_FILES, blobs, carriers::Carriers, catalog::Catalog, ledgers, shards, source::Source,
    with_store,
};

// How often the leader looks for what only a backup has any more.
const REFILL_INTERVAL: Duration = Duration::from_secs(15);

// Brings back what workers that are gone took with them, from the backup that the
// cluster was restored from or from its own newest one.
pub(crate) async fn run(authority: Authority, keyring: Keyring, broker: Arc<Broker>) {
    let refill = Refill {
        authority,
        keyring,
        broker,
    };
    let mut source = Source::default();
    let mut failure = Repeated::at(Level::Error);
    loop {
        let filled = refill.pass(&mut source).await;
        failure.update(
            "data from the backup",
            filled.err().map(|error| error.report().to_string()),
        );
        time::sleep(REFILL_INTERVAL).await;
    }
}

struct Refill {
    authority: Authority,

    keyring: Keyring,

    broker: Arc<Broker>,
}

// What no worker has, and the backup to look for it in.
struct Lost {
    access: OffsiteAccess,

    backup: BackupName,

    blobs: Vec<(HeldBlob, u64)>,

    ledgers: Vec<ledger::Shard>,

    shards: Vec<(DurableClass, Vec<Shard>)>,
}

impl Lost {
    fn is_empty(&self) -> bool {
        self.blobs.is_empty() && self.ledgers.is_empty() && self.shards.is_empty()
    }
}

// What it takes to give workers what a backup has.
pub(crate) struct Filling<'a> {
    pub(crate) authority: &'a Authority,

    pub(crate) broker: &'a Arc<Broker>,

    pub(crate) carriers: Carriers,

    pub(crate) backup: BackupName,

    pub(crate) catalog: &'a Catalog,

    pub(crate) reader: &'a Reader,
}

impl Filling<'_> {
    // A file that the catalog names.
    pub(crate) fn file(&self, space: Space, digest: &ContentDigest) -> Result<&File> {
        self.reader.file(space, digest).ok_or_else(|| {
            Error::corrupt(format!(
                "backup {} doesn't have {digest}, which its catalog names",
                self.backup
            ))
        })
    }

    // The whole content of a small one.
    pub(crate) async fn read(&self, space: Space, digest: &ContentDigest) -> Result<Vec<u8>> {
        let file = self.file(space, digest)?;
        Ok(self.reader.repository().read(file).await?)
    }
}

impl Refill {
    async fn pass(&self, source: &mut Source) -> Result<()> {
        let Some(lost) = self.lost().await? else {
            source.close();
            return Ok(());
        };
        let opened = source.open(lost.access, lost.backup).await?;
        let filling = Filling {
            authority: &self.authority,
            broker: &self.broker,
            carriers: Carriers::new(Arc::clone(&self.broker), opened.reader.repository()),
            backup: lost.backup,
            catalog: &opened.catalog,
            reader: &opened.reader,
        };
        let mut blobs = Vec::new();
        for (blob, bytes) in &lost.blobs {
            blobs.push(blobs::restore(&filling, blob, *bytes));
        }

        let mut ledgers = Vec::new();
        for shard in &lost.ledgers {
            ledgers.push(ledgers::restore(&filling, shard));
        }

        let mut shards = Vec::new();
        for (class, lost) in &lost.shards {
            for shard in lost {
                shards.push(shards::restore(&filling, class, shard));
            }
        }

        // What comes back does so whatever happens to the rest.
        let (blobs, ledgers, shards) = tokio::join!(all(blobs), all(ledgers), all(shards));
        if blobs.restored > 0 {
            diagnostic::info!(
                "{} objects of buckets came back from backup {}",
                blobs.restored,
                lost.backup
            );
        }

        if shards.restored > 0 {
            diagnostic::info!(
                "{} shards of durables came back from backup {}",
                shards.restored,
                lost.backup
            );
        }

        let failure = blobs.failure.or(ledgers.failure).or(shards.failure);
        failure.map_or(Ok(()), Err)
    }

    // Nothing while hosts of before a restore may still come back.
    async fn lost(&self) -> Result<Option<Lost>> {
        if !self.authority.leadership().is_leader() {
            return Ok(None);
        }

        let keyring = self.keyring.clone();
        with_store(&self.authority, move |store| {
            if store.held_since()?.is_some() {
                return Ok(None);
            }

            let Some((access, backup)) = store.offsite_source(&keyring)? else {
                return Ok(None);
            };
            let lost = Lost {
                access,
                backup,
                blobs: store.lost_blobs()?,
                ledgers: store.lost_ledger_shards()?,
                shards: store.lost_shards()?,
            };
            Ok(Some(lost).filter(|lost| !lost.is_empty()))
        })
        .await
    }
}

#[derive(Default)]
struct Filled {
    restored: u64,

    // The first one.
    failure: Option<Error>,
}

async fn all(filling: Vec<impl Future<Output = Result<bool>>>) -> Filled {
    let mut filling = stream::iter(filling).buffer_unordered(CONCURRENT_FILES);
    let mut filled = Filled::default();
    while let Some(result) = filling.next().await {
        match result {
            Ok(restored) => filled.restored += u64::from(restored),
            Err(error) => {
                filled.failure.get_or_insert(error);
            }
        }
    }
    filled
}
