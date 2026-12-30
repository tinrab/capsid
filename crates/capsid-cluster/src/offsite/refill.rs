use std::{sync::Arc, time::Duration};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_core::{
    ErrorReport as _, diagnostic,
    diagnostic::{Level, Repeated},
};
use capsid_error::{Error, Result};
use capsid_host::secret::Keyring;
use capsid_model::{bucket::HeldBlob, offsite::BackupName};
use capsid_offsite::{File, Reader, Space};
use capsid_store::OffsiteAccess;
use futures_util::{StreamExt as _, stream};
use tokio::time;

use crate::offsite::{CONCURRENT_FILES, blobs, carriers::Carriers, source::Source, with_store};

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
}

impl Refill {
    async fn pass(&self, source: &mut Source) -> Result<()> {
        let Some(lost) = self.lost().await? else {
            source.close();
            return Ok(());
        };
        let reader = source.open(lost.access, lost.backup).await?;
        let carriers = Carriers::new(Arc::clone(&self.broker), reader.repository());
        let mut fetching = Vec::new();
        for (blob, bytes) in &lost.blobs {
            let file = reader.file(Space::Project(blob.project), &blob.digest);
            if let Some(file) = file.filter(|file| file.bytes == *bytes) {
                fetching.push(self.fetch_blob(&carriers, reader, blob, file));
            }
        }

        let mut fetching = stream::iter(fetching).buffer_unordered(CONCURRENT_FILES);
        let mut fetched = 0_u64;
        let mut failure = None;
        while let Some(result) = fetching.next().await {
            match result {
                Ok(()) => fetched += 1,
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }

        if fetched > 0 {
            diagnostic::info!(
                "{fetched} objects of buckets came back from backup {}",
                lost.backup
            );
        }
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
            let blobs = store.lost_blobs()?;
            Ok((!blobs.is_empty()).then_some(Lost {
                access,
                backup,
                blobs,
            }))
        })
        .await
    }

    async fn fetch_blob(
        &self,
        carriers: &Carriers,
        reader: &Reader,
        blob: &HeldBlob,
        file: &File,
    ) -> Result<()> {
        let node = {
            let blob = blob.clone();
            with_store(&self.authority, move |store| {
                let holders = store.blob_holders(blob.project, Some(&blob.digest), None, 1)?;
                holders
                    .first()
                    .copied()
                    .ok_or_else(|| Error::busy("no worker takes objects of buckets"))
            })
            .await?
        };
        let mut carrier = carriers.to(node).await?;
        blobs::fetch(&mut carrier, reader.repository(), blob, file).await?;
        let (blob, bytes) = (blob.clone(), file.bytes);
        with_store(&self.authority, move |store| {
            Ok(store.blob_restored(node, &blob, bytes)?)
        })
        .await
    }
}
