use std::{
    collections::{BTreeMap, BTreeSet},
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

use capsid_database::{Result, StoreError};
use capsid_host::FileLock;
use capsid_raft::{
    BasicNode, Command, MemberId, Metrics, Outcome, Raft, ServerState, Timing, Transport,
};
use tokio::{
    runtime,
    sync::watch,
    task::JoinHandle,
    time::{self, Instant},
};

use crate::log::lock_path;

const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);

const PROPOSE_TIMEOUT: Duration = Duration::from_secs(30);

// What a stopping controller has left for its writes together, and then for
// each. Without a quorum none of them can finish.
const STOPPING_GRACE: Duration = Duration::from_secs(3);

const STOPPING_WRITE_GRACE: Duration = Duration::from_millis(500);

#[cfg(not(any(test, feature = "testing")))]
const SNAPSHOT_ENTRIES: u64 = 1024;

// Small enough that a test reaches a snapshot within a few hundred writes.
#[cfg(any(test, feature = "testing"))]
pub(crate) const SNAPSHOT_ENTRIES: u64 = 128;

// A loaded host, such as one booting several VMs, can delay a heartbeat by
// hundreds of milliseconds; a shorter election timeout moves leadership
// between controllers that are all healthy.
const TIMING: Timing = Timing {
    heartbeat: Duration::from_millis(250),
    election: Duration::from_secs(1),
    snapshot_entries: SNAPSHOT_ENTRIES,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Fresh,

    Existing,

    Joining,
}

fn voters(metrics: &Metrics) -> BTreeSet<MemberId> {
    metrics.membership_config.membership().voter_ids().collect()
}

// The term in which the member leads, as far as it knows.
fn leading_term(metrics: &Metrics, member: MemberId) -> Option<u64> {
    (metrics.current_leader == Some(member) && metrics.state == ServerState::Leader)
        .then_some(metrics.current_term)
}

type ReadIndex = Pin<Box<dyn Future<Output = capsid_raft::Result<()>> + Send>>;

// The runtime of the consensus tasks. A store, also one that failed to start,
// may be dropped inside another runtime, where dropping this one would panic.
struct Runtime(Option<runtime::Runtime>);

impl Runtime {
    fn start() -> Result<Self> {
        // no-slop-allow: no-runtime-builder -- the raft group owns its runtime and shuts it down with the member
        let runtime = runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("capsid-raft")
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
    }

    fn spawn<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<JoinHandle<T>> {
        let runtime = self.0.as_ref().ok_or_else(runtime_stopped)?;
        Ok(runtime.spawn(future))
    }

    // Blocks the thread until `future` is done.
    fn run<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<T> {
        let (sender, receiver) = mpsc::sync_channel(1);
        self.spawn(async move {
            let _ = sender.send(future.await);
        })?;
        receiver.recv().ok().ok_or_else(runtime_stopped)
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        // Wait for every task, and the database connections it holds, to end
        // before the files can be reopened. A helper thread may block also
        // inside another runtime.
        if let Some(runtime) = self.0.take() {
            let _ = thread::spawn(move || runtime.shutdown_timeout(STARTUP_TIMEOUT)).join();
        }
    }
}

pub(crate) struct Group {
    runtime: Runtime,

    pub raft: Raft,

    // Holds the transport the raft was started with, whose type `start` erases.
    read_index: Box<dyn Fn() -> ReadIndex + Send + Sync>,

    confirmed: Arc<AtomicU64>,

    leading: watch::Receiver<bool>,

    // When a controller that stops no longer waits for others.
    stopping: watch::Sender<Option<Instant>>,

    // One member per log: a second owner would be a second writer.
    _lock: FileLock,
}

// Without a source, since callers retry only what `StoreError::Authority` holds.
fn runtime_stopped() -> StoreError {
    StoreError::authority("controller consensus runtime stopped")
}

impl Group {
    pub(crate) fn start(
        databases: &[(&'static str, PathBuf)],
        log: &Path,
        mode: Mode,
        member: MemberId,
        transport: impl Transport,
    ) -> Result<Self> {
        let lock = capsid_host::try_lock_file(&lock_path(log))?.ok_or_else(|| {
            StoreError::authority("controller state is already open by another controller process")
        })?;
        let runtime = Runtime::start()?;
        let (databases, log_path) = (databases.to_vec(), log.to_owned());
        let reader = transport.clone();
        let raft = runtime.run(async move {
            let named: Vec<(&str, &Path)> = databases
                .iter()
                .map(|(name, path)| (*name, path.as_path()))
                .collect();
            let raft = capsid_raft::start(member, &log_path, &named, transport, TIMING).await?;
            // The raft core loads its state after `start` returns; an existing
            // log always holds a membership, so wait for it before asking
            // whether this member is the only voter.
            if mode == Mode::Existing {
                raft.wait(Some(STARTUP_TIMEOUT))
                    .metrics(
                        |metrics| !voters(metrics).is_empty(),
                        "controller membership",
                    )
                    .await
                    .map_err(capsid_raft::Error::Wait)?;
            }

            let sole = || voters(&raft.metrics().borrow()) == BTreeSet::from([member]);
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

            raft.wait(Some(STARTUP_TIMEOUT))
                .current_leader(member, "controller leadership")
                .await
                .map_err(capsid_raft::Error::Wait)?;
            // Apply every committed change before the controller serves reads.
            raft.ensure_linearizable()
                .await
                .map_err(capsid_raft::Error::from)?;
            Ok::<_, StoreError>(raft)
        })??;
        let confirmed = Arc::new(AtomicU64::new(0));
        let (sender, leading) = watch::channel(false);
        runtime.spawn(follow(member, raft.clone(), Arc::clone(&confirmed), sender))?;
        let read_index = {
            let raft = raft.clone();
            Box::new(move || {
                let (raft, transport) = (raft.clone(), reader.clone());
                Box::pin(async move { capsid_raft::read_index(&raft, &transport).await })
                    as ReadIndex
            })
        };
        Ok(Self {
            runtime,
            raft,
            read_index,
            confirmed,
            leading,
            stopping: watch::Sender::new(None),
            _lock: lock,
        })
    }

    pub(crate) fn metrics(&self) -> Metrics {
        self.raft.metrics().borrow().clone()
    }

    pub(crate) fn voters(&self) -> BTreeSet<MemberId> {
        voters(&self.raft.metrics().borrow())
    }

    // The address the other members reach the member at.
    pub(crate) fn address(&self, member: MemberId) -> Option<String> {
        self.raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .get_node(&member)
            .map(|node| node.addr.clone())
    }

    pub(crate) fn leading(&self) -> watch::Receiver<bool> {
        self.leading.clone()
    }

    pub(crate) fn stop(&self) {
        self.stopping
            .send_replace(Some(Instant::now() + STOPPING_GRACE));
    }

    pub(crate) fn run<T: Send + 'static>(
        &self,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Result<T> {
        self.runtime.run(future)
    }

    pub(crate) fn propose(&self, database: &str, changeset: Vec<u8>) -> Result<Proposal> {
        let raft = self.raft.clone();
        let command = Command {
            database: database.to_owned(),
            changeset,
        };
        let limit = expiry(self.stopping.subscribe(), PROPOSE_TIMEOUT);
        let proposal = self.run(async move {
            tokio::select! {
                biased;
                outcome = capsid_raft::propose(&raft, command) => Some(outcome),
                () = limit => None,
            }
        })?;
        match proposal {
            Some(Ok(Outcome::Applied)) => Ok(Proposal::Applied),
            Some(Ok(Outcome::Rejected)) => Ok(Proposal::Rejected),
            Some(Err(capsid_raft::Error::NotLeader { .. })) => Ok(Proposal::NotLeader),
            Some(Err(error)) => Err(error.into()),
            None => Err(StoreError::authority(
                "controller change was not applied in time",
            )),
        }
    }

    // Runs on the consensus runtime, whose tasks own the raft's connections,
    // and may be awaited from any other runtime.
    pub(crate) async fn read_index(&self) -> Result<()> {
        let read = time::timeout(CONFIRM_TIMEOUT, (self.read_index)());
        match self.runtime.spawn(read)?.await {
            Ok(Ok(result)) => Ok(result?),
            Ok(Err(_)) => Err(StoreError::busy(
                "the leader's latest changes were not applied in time",
            )),
            Err(_) => Err(runtime_stopped()),
        }
    }

    pub(crate) fn claimed_term(&self, member: MemberId) -> Option<u64> {
        leading_term(&self.raft.metrics().borrow(), member)
    }

    pub(crate) fn confirm(&self, term: u64) -> bool {
        if self.confirmed.load(Ordering::Acquire) == term {
            return true;
        }

        let raft = self.raft.clone();
        let limit = expiry(self.stopping.subscribe(), CONFIRM_TIMEOUT);
        let confirmed = self
            .run(async move {
                tokio::select! {
                    biased;
                    result = raft.ensure_linearizable() => result.is_ok(),
                    () = limit => false,
                }
            })
            .unwrap_or(false);
        if confirmed {
            self.confirmed.store(term, Ordering::Release);
        }
        confirmed
    }
}

// Ends after `limit`, or sooner once the controller stops.
async fn expiry(mut stopping: watch::Receiver<Option<Instant>>, limit: Duration) {
    let stopped = async {
        // Without a sender the group is gone, and with it what waits.
        let until = stopping
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|until| *until);
        let each = Instant::now() + STOPPING_WRITE_GRACE;
        time::sleep_until(until.map_or(each, |until| until.max(each))).await;
    };
    tokio::select! {
        () = time::sleep(limit) => {}
        () = stopped => {}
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
    }
}

async fn follow(
    member: MemberId,
    raft: Raft,
    confirmed: Arc<AtomicU64>,
    leading: watch::Sender<bool>,
) {
    let mut metrics = raft.metrics();
    loop {
        let claimed = leading_term(&metrics.borrow_and_update(), member);
        let value = match claimed {
            Some(term) if confirmed.load(Ordering::Acquire) == term => true,
            Some(term) => {
                let ok = time::timeout(CONFIRM_TIMEOUT, raft.ensure_linearizable())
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
            () = time::sleep(CONFIRM_TIMEOUT), if claimed.is_some() && !value => {}
            () = leading.closed() => return,
        }
    }
}
