use std::{num::NonZeroU64, path::Path};

use capsid_database::Result;
use capsid_model::{
    ClusterId,
    cluster::{Role, WorkerSession},
    execution::{Delivery, Receipt},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::WorkerJournal;

pub fn accept_execution(journal: &mut WorkerJournal, delivery: &Delivery) -> Result<Receipt> {
    journal.accept_execution(delivery, &capsid_host::boot_time()?, UnixMillis::now())
}

// Opens the worker journal at `path` as a worker enrolled in a new cluster
// that has accepted the first controller epoch, and returns its session.
pub fn enrolled_journal(path: &Path) -> Result<(WorkerJournal, WorkerSession)> {
    let mut journal = WorkerJournal::open(path)?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &ContentDigest::of(b"cluster CA"), Role::Worker)?;
    let agent = journal.begin_agent()?.tag;
    journal.accept_controller_epoch(NonZeroU64::MIN)?;
    let session = WorkerSession {
        cluster,
        node: journal.node_id()?,
        agent,
        controller_epoch: NonZeroU64::MIN,
    };
    Ok((journal, session))
}
