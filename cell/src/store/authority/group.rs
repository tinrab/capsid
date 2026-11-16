use std::{
    collections::BTreeMap,
    fs,
    io::Error,
    mem,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
};

use cell_raft::{
    BasicNode, NodeId, REJECTED, Raft, Request, Response, ServerState, Timing, Transport,
    changeset_command,
};
use tokio::sync::watch;

use super::{CONFIRM, PROPOSE, SNAPSHOT_ENTRIES, STARTUP, StoreError, invalid, lock_path};

#[derive(Clone)]
pub(crate) struct Peers {
    pub(crate) root: PathBuf,
}

impl Transport for Peers {
    async fn call(
        &self,
        _target: NodeId,
        node: &BasicNode,
        request: Request,
    ) -> std::io::Result<Response> {
        #[cfg(target_os = "linux")]
        return crate::cluster::controllers::raft(&self.root, &node.addr, request).await;
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (node, request);
            Err(Error::other("controller peers require Linux"))
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Fresh,

    Existing,

    Joining,
}

pub(crate) struct Group {
    runtime: Option<tokio::runtime::Runtime>,
    pub(crate) raft: Raft,

    confirmed: Arc<AtomicU64>,

    leading: watch::Receiver<bool>,
    // One member per log: a second owner would be a second writer.
    _lock: fs::File,
}

pub(crate) fn runtime() -> Result<tokio::runtime::Runtime, StoreError> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("cell-raft")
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
        .map_err(|_| invalid("controller consensus runtime stopped"))
}

impl Group {
    pub(crate) fn start(
        databases: &[(&'static str, PathBuf)],
        log: &Path,
        mode: Mode,
        member: NodeId,
        root: &Path,
    ) -> Result<Self, StoreError> {
        let lock = fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(lock_path(log))?;
        lock.try_lock().map_err(|_| {
            invalid("controller state is already open by another controller process")
        })?;
        let runtime = runtime()?;
        let (databases, log_path, peers) = (
            databases.to_vec(),
            log.to_owned(),
            Peers {
                root: root.to_owned(),
            },
        );
        let raft = wait(&runtime, async move {
            let named: Vec<(&str, &Path)> = databases
                .iter()
                .map(|(name, path)| (*name, path.as_path()))
                .collect();
            let (raft, _) = cell_raft::start_database(
                member,
                &log_path,
                &named,
                peers,
                Timing {
                    heartbeat_millis: 50,
                    election_millis: 150,
                    snapshot_entries: SNAPSHOT_ENTRIES,
                },
            )
            .await?;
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
                    cell_raft::initialize(
                        &raft,
                        BTreeMap::from([(member, BasicNode::new("local"))]),
                    )
                    .await?;
                }
                Mode::Existing if sole() => {
                    raft.trigger().elect().await.map_err(Error::other)?;
                }
                // Other voters elect a leader; a joining member waits for one.
                Mode::Existing | Mode::Joining => return Ok::<_, Error>(raft),
            }

            raft.wait(Some(STARTUP))
                .current_leader(member, "controller leadership")
                .await
                .map_err(Error::other)?;
            // Apply every committed change before the controller serves reads.
            raft.ensure_linearizable().await.map_err(Error::other)?;
            Ok::<_, Error>(raft)
        })??;
        let confirmed = Arc::new(AtomicU64::new(0));
        let (sender, leading) = watch::channel(false);
        runtime.spawn(follow(member, raft.clone(), Arc::clone(&confirmed), sender));
        Ok(Self {
            runtime: Some(runtime),
            raft,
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
            .ok_or_else(|| invalid("controller consensus runtime stopped"))?;
        wait(runtime, future)
    }

    pub(crate) fn propose(&self, database: &str, changeset: &[u8]) -> Result<Proposal, StoreError> {
        let raft = self.raft.clone();
        let command = changeset_command(database, changeset);
        let proposal = self.run(async move {
            tokio::time::timeout(PROPOSE, cell_raft::propose(&raft, command)).await
        })?;
        match proposal {
            Ok(Ok(reply)) if reply == REJECTED => Ok(Proposal::Rejected),
            Ok(Ok(_)) => Ok(Proposal::Applied),
            Ok(Err(error)) if cell_raft::rejected_as_follower(&error) => Ok(Proposal::NotLeader),
            Ok(Err(error)) => Err(invalid(format!(
                "controller change was not accepted: {error}"
            ))),
            Err(_) => Err(invalid("controller change was not applied in time")),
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
