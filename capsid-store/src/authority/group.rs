use std::{
    collections::BTreeMap,
    fs,
    io::Error,
    mem,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use capsid_raft::{BasicNode, Command, NodeId, Outcome, Raft, ServerState, Timing, Transport};
use tokio::sync::watch;

use crate::authority::{CONFIRM, PROPOSE, SNAPSHOT_ENTRIES, STARTUP, StoreError, lock_path};

// A loaded host, such as one booting several VMs, can delay a heartbeat by
// hundreds of milliseconds; a shorter election timeout moves leadership
// between controllers that are all healthy.
const TIMING: Timing = Timing {
    heartbeat: Duration::from_millis(100),
    election: Duration::from_secs(1),
    snapshot_entries: SNAPSHOT_ENTRIES,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Fresh,

    Existing,

    Joining,
}

type ReadIndex = Pin<Box<dyn Future<Output = capsid_raft::Result<()>> + Send>>;

pub(crate) struct Group {
    runtime: Option<tokio::runtime::Runtime>,
    pub raft: Raft,

    // Holds the transport the raft was started with, whose type `start` erases.
    read_index: Box<dyn Fn() -> ReadIndex + Send + Sync>,

    confirmed: Arc<AtomicU64>,

    leading: watch::Receiver<bool>,
    // One member per log: a second owner would be a second writer.
    _lock: fs::File,
}

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, StoreError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("capsid-raft")
        .enable_all()
        .build()?)
}

pub(crate) fn wait<T: Send + 'static>(
    runtime: &tokio::runtime::Runtime,
    future: impl Future<Output = T> + Send + 'static,
) -> Result<T, StoreError> {
    let (sender, receiver) = mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = sender.send(future.await);
    });
    receiver
        .recv()
        .map_err(|_| StoreError::authority("controller consensus runtime stopped"))
}

impl Group {
    pub(crate) fn start(
        databases: &[(&'static str, PathBuf)],
        log: &Path,
        mode: Mode,
        member: NodeId,
        transport: impl Transport,
    ) -> Result<Self, StoreError> {
        let lock = capsid_host::try_lock_file(&lock_path(log))?.ok_or_else(|| {
            StoreError::authority("controller state is already open by another controller process")
        })?;
        let runtime = runtime()?;
        let (databases, log_path) = (databases.to_vec(), log.to_owned());
        let reader = transport.clone();
        let raft = wait(&runtime, async move {
            let named: Vec<(&str, &Path)> = databases
                .iter()
                .map(|(name, path)| (*name, path.as_path()))
                .collect();
            let raft = capsid_raft::start(member, &log_path, &named, transport, TIMING).await?;
            let sole = || {
                let voters: Vec<_> = raft
                    .metrics()
                    .borrow()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .collect();
                voters == [member]
            };
            match mode {
                Mode::Fresh => {
                    capsid_raft::initialize(
                        &raft,
                        BTreeMap::from([(member, BasicNode::new("local"))]),
                    )
                    .await?;
                }
                Mode::Existing if sole() => {
                    raft.trigger()
                        .elect()
                        .await
                        .map_err(capsid_raft::Error::from)?;
                }
                // Other voters elect a leader; a joining member waits for one.
                Mode::Existing | Mode::Joining => return Ok::<_, StoreError>(raft),
            }

            raft.wait(Some(STARTUP))
                .current_leader(member, "controller leadership")
                .await
                .map_err(Error::other)?;
            // Apply every committed change before the controller serves reads.
            raft.ensure_linearizable().await.map_err(Error::other)?;
            Ok::<_, StoreError>(raft)
        })??;
        let confirmed = Arc::new(AtomicU64::new(0));
        let (sender, leading) = watch::channel(false);
        runtime.spawn(follow(member, raft.clone(), Arc::clone(&confirmed), sender));
        let read_index = {
            let raft = raft.clone();
            Box::new(move || {
                let (raft, transport) = (raft.clone(), reader.clone());
                Box::pin(async move { capsid_raft::read_index(&raft, &transport).await })
                    as ReadIndex
            })
        };
        Ok(Self {
            runtime: Some(runtime),
            raft,
            read_index,
            confirmed,
            leading,
            _lock: lock,
        })
    }

    pub(crate) fn leading(&self) -> watch::Receiver<bool> {
        self.leading.clone()
    }

    pub(crate) fn run<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<T, StoreError> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| StoreError::authority("controller consensus runtime stopped"))?;
        wait(runtime, future)
    }

    pub(crate) fn propose(
        &self,
        database: &str,
        changeset: Vec<u8>,
    ) -> Result<Proposal, StoreError> {
        let raft = self.raft.clone();
        let command = Command {
            database: database.to_owned(),
            changeset,
        };
        let proposal = self.run(async move {
            tokio::time::timeout(PROPOSE, capsid_raft::propose(&raft, command)).await
        })?;
        match proposal {
            Ok(Ok(Outcome::Applied)) => Ok(Proposal::Applied),
            Ok(Ok(Outcome::Rejected)) => Ok(Proposal::Rejected),
            Ok(Err(capsid_raft::Error::NotLeader { .. })) => Ok(Proposal::NotLeader),
            Ok(Err(error)) => Err(error.into()),
            Err(_) => Err(StoreError::authority(
                "controller change was not applied in time",
            )),
        }
    }

    // Runs on the consensus runtime, whose tasks own the raft's connections,
    // and may be awaited from any other runtime.
    pub(crate) async fn read_index(&self) -> Result<(), StoreError> {
        let runtime = self
            .runtime
            .as_ref()
            .ok_or_else(|| StoreError::authority("controller consensus runtime stopped"))?;
        let read = runtime.spawn(tokio::time::timeout(CONFIRM, (self.read_index)()));
        match read.await {
            Ok(Ok(result)) => Ok(result?),
            Ok(Err(_)) => Err(StoreError::busy(
                "the leader's latest changes were not applied in time",
            )),
            Err(_) => Err(StoreError::authority(
                "controller consensus runtime stopped",
            )),
        }
    }

    pub(crate) fn claimed_term(&self, member: NodeId) -> Option<u64> {
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow();
        (metrics.current_leader == Some(member) && metrics.state == ServerState::Leader)
            .then_some(metrics.current_term)
    }

    pub(crate) fn confirm(&self, term: u64) -> bool {
        if self.confirmed.load(Ordering::Acquire) == term {
            return true;
        }

        let raft = self.raft.clone();
        let confirmed = self
            .run(async move { tokio::time::timeout(CONFIRM, raft.ensure_linearizable()).await })
            .is_ok_and(|result| result.is_ok_and(|result| result.is_ok()));
        if confirmed {
            self.confirmed.store(term, Ordering::Release);
        }
        confirmed
    }
}

pub(crate) enum Proposal {
    Applied,

    NotLeader,

    Rejected,
}

impl Drop for Group {
    fn drop(&mut self) {
        let raft = self.raft.clone();
        let _ = self.run(async move { raft.shutdown().await });
        // Wait for every task, and the database connections it holds, to end
        // before the files can be reopened. A helper thread may block even when
        // this store is dropped inside another runtime.
        if let Some(runtime) = self.runtime.take() {
            let _ = thread::spawn(move || runtime.shutdown_timeout(STARTUP)).join();
        }
    }
}

async fn follow(
    member: NodeId,
    raft: Raft,
    confirmed: Arc<AtomicU64>,
    leading: watch::Sender<bool>,
) {
    let mut metrics = raft.metrics();
    loop {
        let claimed = {
            let metrics = metrics.borrow_and_update();
            (metrics.current_leader == Some(member) && metrics.state == ServerState::Leader)
                .then_some(metrics.current_term)
        };
        let value = match claimed {
            Some(term) if confirmed.load(Ordering::Acquire) == term => true,
            Some(term) => {
                let ok = tokio::time::timeout(CONFIRM, raft.ensure_linearizable())
                    .await
                    .is_ok_and(|result| result.is_ok());
                if ok {
                    confirmed.store(term, Ordering::Release);
                }
                ok
            }
            None => false,
        };
        leading.send_if_modified(|current| mem::replace(current, value) != value);
        tokio::select! {
            changed = metrics.changed() => {
                if changed.is_err() {
                    return;
                }
            }
            // An unconfirmed claim is retried even without a metrics change.
            _ = tokio::time::sleep(CONFIRM), if claimed.is_some() && !value => {}
            _ = leading.closed() => return,
        }
    }
}
