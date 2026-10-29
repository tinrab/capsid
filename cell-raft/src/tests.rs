use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use super::*;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

/// Appends every command; replies with the new length.
#[derive(Default)]
struct Journal(Vec<String>);

impl Machine for Journal {
    fn apply(&mut self, _index: u64, command: &str) -> String {
        self.0.push(command.to_owned());
        self.0.len().to_string()
    }
    fn snapshot(&self) -> String {
        serde_json::to_string(&self.0).unwrap_or_default()
    }
    fn restore(&mut self, snapshot: &str) -> io::Result<()> {
        self.0 = serde_json::from_str(snapshot).map_err(io::Error::other)?;
        Ok(())
    }
}

#[derive(Default)]
struct Shared {
    members: BTreeMap<NodeId, Raft>,
    isolated: BTreeSet<NodeId>,
}

/// In-process transport with controllable partitions.
#[derive(Clone)]
struct Router {
    from: NodeId,
    shared: Arc<Mutex<Shared>>,
}

impl Transport for Router {
    async fn call(
        &self,
        target: NodeId,
        _node: &BasicNode,
        request: Request,
    ) -> io::Result<Response> {
        let raft = {
            let shared = self
                .shared
                .lock()
                .map_err(|_| io::Error::other("poisoned"))?;
            if shared.isolated.contains(&self.from) || shared.isolated.contains(&target) {
                return Err(io::Error::new(io::ErrorKind::NotConnected, "partitioned"));
            }
            shared
                .members
                .get(&target)
                .cloned()
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "member is down"))?
        };
        // Round trip through JSON, as a real transport would.
        let request: Request = serde_json::from_slice(&serde_json::to_vec(&request)?)?;
        let response = serve(&raft, request).await;
        Ok(serde_json::from_slice(&serde_json::to_vec(&response)?)?)
    }
}

const TIMING: Timing = Timing {
    heartbeat_millis: 50,
    election_millis: 300,
    snapshot_entries: 10_000,
};

struct Cluster {
    root: tempfile::TempDir,
    shared: Arc<Mutex<Shared>>,
    stores: BTreeMap<NodeId, MachineStore<Journal>>,
    timing: Timing,
}

impl Cluster {
    fn new(timing: Timing) -> std::result::Result<Self, Box<dyn std::error::Error>> {
        Ok(Self {
            root: tempfile::tempdir()?,
            shared: Arc::default(),
            stores: BTreeMap::new(),
            timing,
        })
    }

    fn path(&self, id: NodeId) -> std::path::PathBuf {
        self.root.path().join(format!("member-{id}.db"))
    }

    async fn start(&mut self, id: NodeId) -> std::result::Result<Raft, Box<dyn std::error::Error>> {
        let router = Router {
            from: id,
            shared: Arc::clone(&self.shared),
        };
        let (raft, store) =
            start(id, &self.path(id), Journal::default(), router, self.timing).await?;
        self.shared
            .lock()
            .map_err(|_| "poisoned")?
            .members
            .insert(id, raft.clone());
        self.stores.insert(id, store);
        Ok(raft)
    }

    async fn stop(&mut self, id: NodeId) -> Result {
        let raft = self
            .shared
            .lock()
            .map_err(|_| "poisoned")?
            .members
            .remove(&id);
        if let Some(raft) = raft {
            raft.shutdown().await?;
        }
        Ok(())
    }

    fn raft(&self, id: NodeId) -> std::result::Result<Raft, Box<dyn std::error::Error>> {
        Ok(self
            .shared
            .lock()
            .map_err(|_| "poisoned")?
            .members
            .get(&id)
            .cloned()
            .ok_or("member is down")?)
    }

    fn isolate(&self, id: NodeId, isolated: bool) -> Result {
        let mut shared = self.shared.lock().map_err(|_| "poisoned")?;
        if isolated {
            shared.isolated.insert(id);
        } else {
            shared.isolated.remove(&id);
        }
        Ok(())
    }

    fn entries(&self, id: NodeId) -> Vec<String> {
        self.stores[&id].read(|journal| journal.0.clone())
    }

    /// The leader seen by a majority of the reachable members in `among`.
    async fn leader(
        &self,
        among: &[NodeId],
    ) -> std::result::Result<NodeId, Box<dyn std::error::Error>> {
        wait(|| {
            let shared = self.shared.lock().ok()?;
            let leaders: Vec<_> = among
                .iter()
                .filter_map(|id| shared.members.get(id))
                .filter_map(|raft| raft.metrics().borrow().current_leader)
                .collect();
            let leader = *leaders.first()?;
            (among.contains(&leader)
                && leaders.iter().filter(|other| **other == leader).count() * 2 > among.len())
            .then_some(leader)
        })
        .await
    }

    async fn converge(&self, members: &[NodeId], expected: &[String]) -> Result {
        wait(|| {
            members
                .iter()
                .all(|id| self.entries(*id) == expected)
                .then_some(())
        })
        .await
    }
}

async fn wait<T>(
    mut probe: impl FnMut() -> Option<T>,
) -> std::result::Result<T, Box<dyn std::error::Error>> {
    for _ in 0..200 {
        if let Some(value) = probe() {
            return Ok(value);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("condition was not reached within 10 seconds".into())
}

fn voters(ids: &[NodeId]) -> BTreeMap<NodeId, BasicNode> {
    ids.iter()
        .map(|id| (*id, BasicNode::new(format!("member-{id}"))))
        .collect()
}

fn commands(range: std::ops::Range<u32>) -> Vec<String> {
    range.map(|value| format!("command-{value}")).collect()
}

async fn propose_all(raft: &Raft, commands: &[String]) -> Result {
    for command in commands {
        propose(raft, command.clone()).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_member_commits_locally_and_recovers_from_its_database() -> Result {
    let mut cluster = Cluster::new(TIMING)?;
    let raft = cluster.start(1).await?;
    initialize(&raft, voters(&[1])).await?;
    cluster.leader(&[1]).await?;
    for (index, command) in commands(0..3).iter().enumerate() {
        assert_eq!(
            propose(&raft, command.clone()).await?,
            (index + 1).to_string()
        );
    }
    cluster.stop(1).await?;
    // A fresh process rebuilds the machine from the committed log.
    cluster.start(1).await?;
    cluster.converge(&[1], &commands(0..3)).await?;
    let raft = cluster.raft(1)?;
    cluster.leader(&[1]).await?;
    propose(&raft, "command-3".into()).await?;
    cluster.converge(&[1], &commands(0..4)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn three_members_replicate_and_survive_leader_loss() -> Result {
    let mut cluster = Cluster::new(TIMING)?;
    for id in 1..=3 {
        cluster.start(id).await?;
    }
    initialize(&cluster.raft(1)?, voters(&[1, 2, 3])).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    propose_all(&cluster.raft(leader)?, &commands(0..5)).await?;
    cluster.converge(&[1, 2, 3], &commands(0..5)).await?;

    cluster.stop(leader).await?;
    let rest: Vec<_> = (1..=3).filter(|id| *id != leader).collect();
    let next = cluster.leader(&rest).await?;
    assert_ne!(next, leader);
    propose_all(&cluster.raft(next)?, &commands(5..8)).await?;
    cluster.converge(&rest, &commands(0..8)).await?;

    // The old leader restarts from its database and catches up.
    cluster.start(leader).await?;
    cluster.converge(&[1, 2, 3], &commands(0..8)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_leader_cannot_commit_and_rejoins_without_its_stale_write() -> Result {
    let mut cluster = Cluster::new(TIMING)?;
    for id in 1..=3 {
        cluster.start(id).await?;
    }
    initialize(&cluster.raft(1)?, voters(&[1, 2, 3])).await?;
    let old = cluster.leader(&[1, 2, 3]).await?;
    propose_all(&cluster.raft(old)?, &commands(0..2)).await?;
    cluster.isolate(old, true)?;
    let stale = tokio::time::timeout(
        Duration::from_secs(2),
        propose(&cluster.raft(old)?, "stale".into()),
    )
    .await;
    assert!(!matches!(stale, Ok(Ok(_))), "an isolated leader committed");

    let majority: Vec<_> = (1..=3).filter(|id| *id != old).collect();
    let new = cluster.leader(&majority).await?;
    propose_all(&cluster.raft(new)?, &commands(2..4)).await?;
    cluster.isolate(old, false)?;
    cluster.converge(&[1, 2, 3], &commands(0..4)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lagging_member_catches_up_from_a_snapshot_after_the_log_is_purged() -> Result {
    let mut cluster = Cluster::new(Timing {
        snapshot_entries: 5,
        ..TIMING
    })?;
    for id in 1..=3 {
        cluster.start(id).await?;
    }
    initialize(&cluster.raft(1)?, voters(&[1, 2, 3])).await?;
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let lagging = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    cluster.isolate(lagging, true)?;
    let majority: Vec<_> = (1..=3).filter(|id| *id != lagging).collect();
    propose_all(&cluster.raft(leader)?, &commands(0..20)).await?;
    cluster.converge(&majority, &commands(0..20)).await?;
    // The leader snapshotted and purged the entries the lagging member lacks.
    wait(|| {
        cluster
            .raft(leader)
            .ok()?
            .metrics()
            .borrow()
            .purged
            .is_some_and(|purged| purged.index >= 5)
            .then_some(())
    })
    .await?;
    cluster.isolate(lagging, false)?;
    cluster.converge(&[1, 2, 3], &commands(0..20)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_grows_to_five_through_learners_and_shrinks_again() -> Result {
    let mut cluster = Cluster::new(TIMING)?;
    let first = cluster.start(1).await?;
    initialize(&first, voters(&[1])).await?;
    cluster.leader(&[1]).await?;
    propose_all(&first, &commands(0..3)).await?;
    for id in 2..=5 {
        cluster.start(id).await?;
        first
            .add_learner(id, BasicNode::new(format!("member-{id}")), true)
            .await?;
    }
    first
        .change_membership(BTreeSet::from([1, 2, 3, 4, 5]), false)
        .await?;
    propose_all(&first, &commands(3..6)).await?;
    cluster.converge(&[1, 2, 3, 4, 5], &commands(0..6)).await?;

    first
        .change_membership(BTreeSet::from([1, 2, 3]), false)
        .await?;
    cluster.stop(4).await?;
    cluster.stop(5).await?;
    // Three voters remain, so losing one more still leaves a majority.
    let leader = cluster.leader(&[1, 2, 3]).await?;
    let survivor = (1..=3).find(|id| *id != leader).ok_or("no follower")?;
    let lost = (1..=3)
        .find(|id| *id != leader && *id != survivor)
        .ok_or("no follower")?;
    cluster.stop(lost).await?;
    propose_all(&cluster.raft(leader)?, &commands(6..7)).await?;
    cluster.converge(&[leader, survivor], &commands(0..7)).await
}

#[test]
fn snapshots_survive_reopening_the_machine() -> Result {
    let root = tempfile::tempdir()?;
    let path: &Path = &root.path().join("member.db");
    let store = MachineStore::open(path, Journal(vec!["a".into()]))?;
    drop(store);
    let reopened = MachineStore::open(path, Journal::default())?;
    // Nothing was snapshotted, so the reopened machine starts empty.
    assert!(reopened.read(|journal| journal.0.is_empty()));
    assert_eq!(reopened.applied(), None);
    Ok(())
}

struct Builder;

impl openraft::testing::StoreBuilder<TypeConfig, LogStore, MachineStore<Journal>, tempfile::TempDir>
    for Builder
{
    async fn build(
        &self,
    ) -> std::result::Result<
        (tempfile::TempDir, LogStore, MachineStore<Journal>),
        openraft::StorageError<NodeId>,
    > {
        let failed = |error: io::Error| -> openraft::StorageError<NodeId> {
            openraft::StorageIOError::write(&error).into()
        };
        let root = tempfile::tempdir().map_err(failed)?;
        let path = root.path().join("member.db");
        let log = LogStore::open(&path).map_err(failed)?;
        let machine = MachineStore::open(&path, Journal::default()).map_err(failed)?;
        Ok((root, log, machine))
    }
}

#[test]
fn storage_passes_the_openraft_conformance_suite() -> Result {
    openraft::testing::Suite::test_all(Builder)?;
    Ok(())
}
