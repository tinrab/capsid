mod simulation;

use std::{collections::BTreeMap, error, fmt::Debug, fs, pin::pin, slice, sync::Mutex};

use capsid_core::{Category, testing::Result, units::KIB};
use capsid_host::secret::SealingKey;
use capsid_model::{
    AttemptId, InstanceId, LedgerId, ProjectId, RequestId,
    ledger::{
        Answer, Append, AppendOutcome, Appended, Call, Claimant, Claimed, DEDUPE_WINDOW_MS,
        DEFAULT_APPEND_RATE, EntryHeader, EntryKind, PageHeader, Writer,
    },
    private_network::LedgerRoute,
    time::UnixMillis,
};
use tokio::{task, time::Instant};

use super::*;
use crate::{
    authority::{Asking, LedgerAuthority},
    protocol::{Ask, Bodies, Sequencers, Telling},
};

const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

// Workers that reach each other's `Ledgers` directly, through the encoded
// messages, unless a test took one down.
#[derive(Default)]
struct Network {
    workers: Mutex<BTreeMap<NodeId, Ledgers>>,

    down: Mutex<BTreeSet<NodeId>>,

    // How far the leader says that the named readers are.
    read: Mutex<u64>,
}

#[derive(Clone)]
struct Link {
    from: NodeId,

    network: Arc<Network>,
}

impl Peers<Request, Reply> for Link {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move {
            if lock(&self.network.down).contains(&node)
                || lock(&self.network.down).contains(&self.from)
            {
                return Err(Error::busy(format!("worker {node} is down")));
            }

            let target = lock(&self.network.workers)
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::not_found("no such worker"))?;
            let reply = target
                .serve(self.from, Request::decode(&request.encode()?)?)
                .await?;
            Reply::decode(&reply.encode()?)
        })
    }
}

impl Sequencers for Link {
    fn ask(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Telling<'_> {
        Box::pin(async move {
            let target = lock(&self.network.workers)
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::not_found("no such worker"))?;
            target.answer(self.from, ask, bodies).await
        })
    }
}

// The leader's key for each shard, as every worker gets it.
fn key(shard: ShardId) -> Asking<'static, SealingKey> {
    Box::pin(async move {
        Ok(SealingKey::from_bytes(
            shard.as_uuid().as_bytes().repeat(2).as_slice(),
        )?)
    })
}

impl LedgerAuthority for Link {
    fn key(&self, shard: ShardId) -> Asking<'_, SealingKey> {
        key(shard)
    }

    fn floor(&self, _shard: ShardId) -> Asking<'_, Option<u64>> {
        Box::pin(async { Ok(Some(*lock(&self.network.read))) })
    }
}

struct Fixture {
    _directory: tempfile::TempDir,

    network: Arc<Network>,

    nodes: Vec<NodeId>,

    roots: Vec<StateRoot>,

    terms: LedgerTerms,

    route: ShardRoute,
}

impl Fixture {
    fn create(count: usize) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let network = Arc::new(Network::default());
        let mut nodes: Vec<NodeId> = (0..count).map(|_| NodeId::new()).collect();
        nodes.sort();
        let mut roots = Vec::new();
        for (position, node) in nodes.iter().enumerate() {
            let root = StateRoot::new(directory.path().join(position.to_string()));
            let link = Link {
                from: *node,
                network: Arc::clone(&network),
            };
            let ledgers = Ledgers::open(
                root.clone(),
                Arc::new(link.clone()),
                Arc::new(link.clone()),
                Arc::new(link),
            )?;
            lock(&network.workers).insert(*node, ledgers);
            roots.push(root);
        }

        let terms = LedgerTerms {
            ledger: LedgerId::new(),
            project: ProjectId::DEFAULT,
            clients: Vec::new(),
            max_bytes: 1 << 30,
            entry_bytes: 1 << 20,
            append_rate: DEFAULT_APPEND_RATE,
            snapshot_bytes: 1 << 28,
            keep_snapshots: 2,
            hold_bytes: None,
            storage_full: false,
            spent: None,
        };
        let route = ShardRoute {
            id: ShardId::new(),
            number: 0,
            parent: None,
            opened: false,
            generation: 1,
            sequencer: Some(nodes[0]),
            replicas: nodes.iter().copied().take(3).collect(),
            previous: Vec::new(),
            holder: None,
            settled: false,
            stopped: None,
            reached: 0,
            epoch: 0,
            ended: None,
            reopen: false,
            copying: false,
            faults: Vec::new(),
        };
        Ok(Self {
            _directory: directory,
            network,
            nodes,
            roots,
            terms,
            route,
        })
    }

    fn ledgers(&self, node: NodeId) -> Result<Ledgers> {
        Ok(lock(&self.network.workers)
            .get(&node)
            .cloned()
            .ok_or("no such worker")?)
    }

    // Gives the shard's workers the route, as the controller would.
    fn publish(&self, route: &ShardRoute) -> Result {
        for node in &self.nodes {
            let routes = routes_of(*node, &self.terms, slice::from_ref(route));
            self.ledgers(*node)?.route(*node, &routes)?;
        }
        Ok(())
    }

    fn sequencer(&self) -> Result<NodeId> {
        Ok(self.route.sequencer.ok_or("the shard has no sequencer")?)
    }

    // Publishes the route, waits for its sequencer to report itself started,
    // and publishes it as settled.
    async fn settle(&mut self, route: ShardRoute) -> Result<u64> {
        self.route = route;
        self.route.settled = false;
        self.publish(&self.route.clone())?;
        let sequencer = self.ledgers(self.sequencer()?)?;
        let deadline = Instant::now() + SETTLE_TIMEOUT;
        let end = loop {
            if let Some(settled) = sequencer
                .settled()
                .into_iter()
                .find(|settled| settled.generation == self.route.generation)
            {
                break settled.end;
            }

            if Instant::now() >= deadline {
                return Err("the sequencer did not start".into());
            }
            time::sleep(Duration::from_millis(10)).await;
        };
        self.route.previous.clear();
        self.route.settled = true;
        self.publish(&self.route.clone())?;
        Ok(end)
    }

    async fn call(&self, call: Call, bodies: Vec<Vec<u8>>) -> Result<(Answer, Vec<Vec<u8>>)> {
        let node = self.sequencer()?;
        Ok(self
            .ledgers(node)?
            .call(node, self.route.id, call, bodies)
            .await?)
    }

    async fn append(&self, data: &str) -> Result<Appended> {
        let append = Append {
            request_id: RequestId::new(),
            epoch: None,
            expect_next: None,
        };
        let call = Call::Append {
            writer: Writer::Operator,
            appends: vec![append],
        };
        match self.call(call, vec![data.as_bytes().to_vec()]).await? {
            (Answer::Appended { outcomes }, _) => match outcomes.as_slice() {
                [AppendOutcome::Appended(appended)] => Ok(*appended),
                other => Err(format!("unexpected outcomes {other:?}").into()),
            },
            (other, _) => Err(format!("unexpected answer {other:?}").into()),
        }
    }

    async fn read(&self, from: u64) -> Result<(PageHeader, Vec<Vec<u8>>)> {
        let call = Call::Read {
            from,
            limit: 1000,
            wait_ms: 0,
        };
        match self.call(call, Vec::new()).await? {
            (Answer::Page(page), bodies) => Ok((page, bodies)),
            (other, _) => Err(format!("unexpected answer {other:?}").into()),
        }
    }
}

// What the controller tells worker `node` of a ledger with these shards.
fn routes_of(node: NodeId, terms: &LedgerTerms, shards: &[ShardRoute]) -> Routes {
    let kept = shards.iter().filter(|route| route.keeps(node));
    Routes {
        ledgers: vec![LedgerRoute {
            terms: terms.clone(),
            shards: kept.cloned().collect(),
        }],
        ..Routes::default()
    }
}

fn category<T: Debug>(result: Result<T>) -> Option<Category> {
    match result {
        Ok(_) => None,
        Err(error) => error.downcast_ref::<Error>().map(Error::category),
    }
}

// What a worker that was taken over can ask of a ledger's sequencer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_calls_come_only_from_workers_whose_sandboxes_bind_the_ledger() -> Result {
    let mut fixture = Fixture::create(3)?;
    let (client, stranger) = (NodeId::new(), NodeId::new());
    fixture.terms.clients = vec![client];
    fixture.settle(fixture.route.clone()).await?;
    let sequencer = fixture.ledgers(fixture.sequencer()?)?;
    let ask = async |from, call: Call| {
        let bodies = vec![Vec::new()];
        let answer = sequencer.call(from, fixture.route.id, call, bodies).await;
        category(answer.map_err(Into::into))
    };
    assert_eq!(ask(client, Call::Tail).await, None);
    assert_eq!(
        ask(stranger, Call::Tail).await,
        Some(Category::PermissionDenied)
    );
    // Nor is a worker the operator, whose writes no claim stops.
    let claim = Call::Claim {
        writer: Writer::Operator,
        request_id: RequestId::new(),
        expect_next: None,
    };
    assert_eq!(ask(client, claim).await, Some(Category::PermissionDenied));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_retry_of_a_snapshot_waits_for_a_majority_to_hold_it() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    fixture.append("1").await?;
    let request_id = RequestId::new();
    let put = || Call::PutSnapshot {
        writer: Writer::Operator,
        request_id,
        epoch: None,
        index: 1,
        offset: 0,
        last: true,
        objects: false,
    };
    let state = || vec![b"state".to_vec()];
    lock(&fixture.network.down).extend([fixture.nodes[1], fixture.nodes[2]]);
    let mut first = pin!(fixture.call(put(), state()));
    let wait = Duration::from_millis(300);
    assert!(time::timeout(wait, &mut first).await.is_err());
    let mut again = pin!(fixture.call(put(), state()));
    assert!(time::timeout(wait, &mut again).await.is_err());

    lock(&fixture.network.down).clear();
    let (answer, _) = again.await?;
    assert!(matches!(answer, Answer::Snapshot(_)));
    let mut holders = 0;
    for root in &fixture.roots {
        let snapshots = root.ledger_shard(fixture.route.id).join("snapshots");
        holders += fs::read_dir(snapshots)?.count();
    }
    assert!(holders >= 2, "{holders} replicas hold the snapshot");
    Ok(())
}

// A reader that stands still would otherwise fill the shard of its database.
#[tokio::test(start_paused = true)]
async fn test_a_slow_reader_holds_back_a_trim_only_so_far() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.terms.hold_bytes = Some(40 * KIB);
    fixture.settle(fixture.route.clone()).await?;
    for _ in 0..10 {
        fixture.append(&"x".repeat(10 << 10)).await?;
    }

    let put = Call::PutSnapshot {
        writer: Writer::Operator,
        request_id: RequestId::new(),
        epoch: None,
        index: 10,
        offset: 0,
        last: true,
        objects: false,
    };
    fixture.call(put, vec![b"state".to_vec()]).await?;
    // Nobody retries an append so late.
    time::sleep(Duration::from_millis(2 * DEDUPE_WINDOW_MS)).await;
    let trim = async || {
        let trim = Call::Trim {
            writer: Writer::Operator,
            epoch: None,
            through: 10,
        };
        match fixture.call(trim, Vec::new()).await? {
            (Answer::Trimmed(trimmed), _) => Ok(trimmed.first),
            (other, _) => Err(format!("unexpected answer {other:?}").into()),
        }
    };
    let first: Result<u64> = trim().await;
    assert_eq!(first?, 8);
    *lock(&fixture.network.read) = 9;
    let first: Result<u64> = trim().await;
    assert_eq!(first?, 10);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_restarted_worker_keeps_its_entries() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    fixture.append("kept").await?;

    // The sequencer's worker restarts with what its files hold.
    let node = fixture.sequencer()?;
    let link = Link {
        from: node,
        network: Arc::clone(&fixture.network),
    };
    let restarted = Ledgers::open(
        fixture.roots[0].clone(),
        Arc::new(link.clone()),
        Arc::new(link.clone()),
        Arc::new(link),
    )?;
    lock(&fixture.network.workers).insert(node, restarted);
    let mut again = fixture.route.clone();
    again.generation = 2;
    fixture.settle(again).await?;
    let (page, bodies) = fixture.read(1).await?;
    assert_eq!(page.next, 2);
    assert_eq!(bodies, vec![b"kept".to_vec()]);

    // A shard with no sequencer keeps its entries.
    let directory = fixture.roots[1].ledger_shard(fixture.route.id);
    assert!(directory.exists());
    let held = ShardRoute {
        sequencer: None,
        ..fixture.route.clone()
    };
    fixture.publish(&held)?;
    assert!(directory.exists());

    // Neither does it go because a restored state doesn't know it.
    let restored = Routes {
        keep_unnamed: true,
        ..Routes::default()
    };
    let ledgers = fixture.ledgers(fixture.nodes[1])?;
    ledgers.route(fixture.nodes[1], &restored)?;
    assert!(directory.exists());

    fixture.publish(&fixture.route)?;
    ledgers.store(fixture.route.id).await?;
    assert!(directory.exists());

    ledgers.route(fixture.nodes[1], &Routes::default())?;
    assert!(!directory.exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_sequencer_that_started_too_late_is_dropped() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    let node = fixture.sequencer()?;
    let ledgers = fixture.ledgers(node)?;
    let first = ledgers.kept(fixture.route.id).ok_or("no such shard")?;
    let Tried::Serving(late) = ledgers.try_start(node, &first).await? else {
        return Err("the sequencer did not start".into());
    };

    let mut moved = fixture.route.clone();
    moved.generation = 2;
    moved.sequencer = Some(fixture.nodes[1]);
    fixture.settle(moved).await?;
    ledgers.started(node, &first, late);
    assert!(lock(&ledgers.0.state).sequencing.is_empty());
    assert!(ledgers.report().is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_fork_starts_from_a_snapshot_and_takes_only_its_copy_until_done() -> Result {
    let mut fixture = Fixture::create(3)?;
    let mut copying = fixture.route.clone();
    copying.copying = true;
    fixture.settle(copying).await?;
    assert_eq!(category(fixture.append("x").await), Some(Category::Busy));

    let writer = Writer::Attempt {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    };
    let holder = Claimant {
        index: 4,
        writer,
        data: Some("10.0.0.7:5432".to_owned()),
    };
    let import = |offset: u64, last: bool| Call::ImportSnapshot {
        index: 5,
        offset,
        last,
        epoch: 2,
        holder: Some(holder.clone()),
        objects: false,
    };
    let (answer, _) = fixture
        .call(import(0, false), vec![b"state".to_vec()])
        .await?;
    assert_eq!(answer, Answer::Part { offset: 5 });
    let (answer, _) = fixture
        .call(import(5, true), vec![b" at 5".to_vec()])
        .await?;
    let Answer::Snapshot(snapshot) = answer else {
        return Err("the snapshot was not stored".into());
    };
    assert_eq!((snapshot.index, snapshot.epoch), (5, 2));
    assert_eq!(snapshot.holder.as_ref(), Some(&holder));

    let header = |index: u64| EntryHeader {
        index,
        generation: 9,
        epoch: 2,
        claim: Some(holder.index),
        kind: EntryKind::Data,
        writer,
        request_id: RequestId::new(),
        committed_at: UnixMillis::from_ms(1),
        size_bytes: 1,
        successors: Vec::new(),
    };
    let entries = Call::ImportEntries {
        entries: vec![header(6), header(7)],
    };
    let bodies = vec![b"6".to_vec(), b"7".to_vec()];
    let (answer, _) = fixture.call(entries.clone(), bodies.clone()).await?;
    assert_eq!(answer, Answer::Imported { next: 8 });
    // Another copy of the same fork put them in, and this one goes on from the
    // fork's tail.
    assert_eq!(
        category(fixture.call(entries, bodies).await),
        Some(Category::Busy)
    );
    let finish = Call::FinishImport {
        request_id: RequestId::new(),
    };
    let (answer, _) = fixture.call(finish, Vec::new()).await?;
    assert!(matches!(
        answer,
        Answer::Claimed(Claimed {
            epoch: 3,
            index: 8,
            ..
        })
    ));

    // The copy is done: the fork takes every call, and no more imports.
    let mut done = fixture.route.clone();
    done.copying = false;
    fixture.publish(&done)?;
    fixture.route = done;
    let (page, _) = fixture.read(1).await?;
    assert_eq!(page.trimmed.map(|snapshot| snapshot.index), Some(5));
    assert_eq!((page.next, page.entries.len()), (1, 0));
    let (page, bodies) = fixture.read(6).await?;
    let read: Vec<(u64, EntryKind, Writer)> = page
        .entries
        .iter()
        .map(|entry| (entry.index, entry.kind, entry.writer))
        .collect();
    assert_eq!(
        read,
        [
            (6, EntryKind::Data, writer),
            (7, EntryKind::Data, writer),
            (8, EntryKind::Release, Writer::Operator),
        ]
    );
    assert_eq!(bodies[..2], [b"6".to_vec(), b"7".to_vec()]);
    assert_eq!(
        category(fixture.call(import(0, true), vec![b"x".to_vec()]).await),
        Some(Category::Conflict)
    );
    Ok(())
}

// An append holds the log's progress while it writes to the store, and a
// report needs both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_appends_and_reports_do_not_block_each_other() -> Result {
    let mut fixture = Fixture::create(1)?;
    fixture.settle(fixture.route.clone()).await?;
    let ledgers = fixture.ledgers(fixture.sequencer()?)?;
    let reporting = task::spawn_blocking(move || {
        for _ in 0..500 {
            if let Some(report) = ledgers.report() {
                ledgers.reported(report.sequence);
            }
        }
    });
    let appending = async {
        for _ in 0..100 {
            fixture.append("x").await?;
        }
        Ok::<_, Box<dyn error::Error>>(())
    };
    time::timeout(SETTLE_TIMEOUT, appending).await??;
    time::timeout(SETTLE_TIMEOUT, reporting).await??;
    Ok(())
}
