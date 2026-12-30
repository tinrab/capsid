mod blobs;
mod carriers;
mod catalog;
mod files;
mod job;
mod ledgers;
mod refill;
mod shards;
pub(crate) mod source;
mod wire;
mod worker;

use std::{sync::Arc, time::Duration};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
};
use capsid_error::Result;
use capsid_fault as fault;
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::time::UnixMillis;
use capsid_offsite::{Bucket, Repository};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, OffsiteAccess};
use tokio::{sync::watch, task, time};
pub(crate) use worker::serve;

use crate::offsite::job::{Job, Known};

const POLL_INTERVAL: Duration = Duration::from_secs(2);

// Files that are read and sent at once.
const CONCURRENT_FILES: usize = 4;

pub fn repository(access: OffsiteAccess) -> Result<Repository> {
    let bucket = Bucket::create(&access.location, &access.credentials)?;
    Ok(Repository::new(bucket, access.key))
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

async fn deposed(mut leading: watch::Receiver<bool>) {
    let _ = leading.wait_for(|leading| !leading).await;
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
    // The next leader may already make a backup of pieces that this one is about
    // to delete.
    let made = tokio::select! {
        made = job.make(plan, known) => made,
        () = deposed(authority.leadership().changes()) => {
            *known = None;
            return Ok(());
        }
    };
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
