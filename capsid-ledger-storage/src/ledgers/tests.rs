use std::{collections::BTreeMap, fmt::Debug, fs, sync::Mutex};

use capsid_core::{Category, testing::Result};
use capsid_host::secret::SealingKey;
use capsid_model::{
    AttemptId, FaultId, InstanceId, ProjectId, RequestId,
    ledger::{
        Answer, Appended, Claimed, DEFAULT_APPEND_RATE, EntryHeader, EntryKind, PageHeader, Trimmed,
    },
};
use tokio::time::Instant;

use super::*;
use crate::keys::{Asking, LedgerKeys};

const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

// Workers that reach each other's `Ledgers` directly, through the encoded
// messages, unless a test took one down.
#[derive(Default)]
struct Network {
    workers: Mutex<BTreeMap<NodeId, Ledgers>>,

    down: Mutex<BTreeSet<NodeId>>,
}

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

// The leader's keys as every worker gets them: one per ledger.
struct Keys;

impl LedgerKeys for Keys {
    fn key(&self, ledger: LedgerId) -> Asking<'_> {
        Box::pin(async move {
            Ok(SealingKey::from_bytes(
                ledger.as_uuid().as_bytes().repeat(2).as_slice(),
            )?)
        })
    }
}

struct Fixture {
    _directory: tempfile::TempDir,

    network: Arc<Network>,

    nodes: Vec<NodeId>,

    roots: Vec<StateRoot>,

    ledger: LedgerId,

    route: LedgerRoute,
}

fn writer() -> Writer {
    Writer::Attempt {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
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
            let ledgers = Ledgers::new(
                root.clone(),
                Arc::new(Link {
                    from: *node,
                    network: Arc::clone(&network),
                }),
                Arc::new(Keys),
            );
            lock(&network.workers).insert(*node, ledgers);
            roots.push(root);
        }

        let ledger = LedgerId::new();
        let route = LedgerRoute {
            ledger,
            project: ProjectId::DEFAULT,
            generation: 1,
            sequencer: nodes[0],
            replicas: nodes.iter().copied().take(3).collect(),
            previous: Vec::new(),
            clients: Vec::new(),
            max_bytes: 1 << 30,
            batch_bytes: 1 << 20,
            append_rate: DEFAULT_APPEND_RATE,
            snapshot_bytes: 1 << 28,
            keep_snapshots: 2,
            storage_full: false,
            spent: None,
            holder: None,
            settled: false,
            call_only: false,
            copying: false,
            faults: Vec::new(),
        };
        Ok(Self {
            _directory: directory,
            network,
            nodes,
            roots,
            ledger,
            route,
        })
    }

    fn ledgers(&self, node: NodeId) -> Result<Ledgers> {
        Ok(lock(&self.network.workers)
            .get(&node)
            .cloned()
            .ok_or("no such worker")?)
    }

    // Gives every worker the route, as the controller would.
    fn publish(&self, route: &LedgerRoute) -> Result {
        for node in &self.nodes {
            let routes = Routes {
                ledgers: vec![LedgerRoute {
                    call_only: !route.keeps(*node),
                    ..route.clone()
                }],
                ..Routes::default()
            };
            self.ledgers(*node)?.route(*node, &routes)?;
        }
        Ok(())
    }

    // Publishes the route, waits for its sequencer to report itself started,
    // and publishes it as settled.
    async fn settle(&mut self, route: LedgerRoute) -> Result<u64> {
        self.route = route;
        self.route.settled = false;
        self.publish(&self.route.clone())?;
        let sequencer = self.ledgers(self.route.sequencer)?;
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
        let node = self.route.sequencer;
        Ok(self
            .ledgers(node)?
            .call(node, self.ledger, call, bodies)
            .await?)
    }

    async fn append(
        &self,
        writer: Writer,
        epoch: Option<u64>,
        entries: &[&str],
    ) -> Result<Appended> {
        let bodies = entries
            .iter()
            .map(|entry| entry.as_bytes().to_vec())
            .collect();
        let call = Call::Append {
            writer,
            request_id: RequestId::new(),
            epoch,
            expect_next: None,
        };
        match self.call(call, bodies).await? {
            (Answer::Appended(appended), _) => Ok(appended),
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

    async fn claim(&self, writer: Writer, expect_next: Option<u64>) -> Result<Claimed> {
        let call = Call::Claim {
            writer,
            request_id: RequestId::new(),
            expect_next,
        };
        match self.call(call, Vec::new()).await? {
            (Answer::Claimed(claimed), _) => Ok(claimed),
            (other, _) => Err(format!("unexpected answer {other:?}").into()),
        }
    }
}

fn category<T: Debug>(result: Result<T>) -> Option<Category> {
    match result {
        Ok(_) => None,
        Err(error) => error.downcast_ref::<Error>().map(Error::category),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_an_append_is_acknowledged_at_a_majority_and_read_back() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    lock(&fixture.network.down).insert(fixture.nodes[2]);
    let appended = fixture
        .append(Writer::Operator, None, &["one", "two"])
        .await?;
    assert_eq!((appended.start, appended.end, appended.epoch), (1, 2, 0));
    let (page, bodies) = fixture.read(1).await?;
    assert_eq!(page.entries.len(), 2);
    assert_eq!(page.entries[1].kind, EntryKind::Data);
    assert_eq!(bodies, vec![b"one".to_vec(), b"two".to_vec()]);
    assert_eq!(page.next, 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_calls_wait_for_the_sequencer_to_settle_and_follow_the_route() -> Result {
    let fixture = Fixture::create(3)?;
    fixture.publish(&fixture.route)?;
    let refused = fixture.append(Writer::Operator, None, &["early"]).await;
    assert_eq!(category(refused), Some(Category::Busy));
    let other = fixture.nodes[1];
    let refused = fixture
        .ledgers(other)?
        .call(
            other,
            fixture.ledger,
            Call::Tail {
                linearizable: false,
            },
            Vec::new(),
        )
        .await;
    assert_eq!(category(refused.map_err(Into::into)), Some(Category::Busy));
    Ok(())
}

// What a worker that was taken over can ask of a ledger's sequencer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_calls_come_only_from_workers_whose_sandboxes_bind_the_ledger() -> Result {
    let mut fixture = Fixture::create(3)?;
    let (client, stranger) = (NodeId::new(), NodeId::new());
    let route = LedgerRoute {
        clients: vec![client],
        ..fixture.route.clone()
    };
    fixture.settle(route).await?;
    let sequencer = fixture.ledgers(fixture.route.sequencer)?;
    let ask = async |from, call: Call| {
        let bodies = Vec::new();
        let answer = sequencer.call(from, fixture.ledger, call, bodies).await;
        category(answer.map_err(Into::into))
    };
    let tail = || Call::Tail {
        linearizable: false,
    };
    assert_eq!(ask(client, tail()).await, None);
    assert_eq!(
        ask(stranger, tail()).await,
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
async fn test_claims_fence_writers_and_a_release_takes_only_a_claim() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    let (first, second) = (writer(), writer());
    fixture.append(first, None, &["unclaimed"]).await?;
    assert_eq!(
        category(fixture.claim(first, Some(5)).await),
        Some(Category::Conflict)
    );
    let claimed = fixture.claim(first, Some(2)).await?;
    assert_eq!((claimed.epoch, claimed.index), (1, 2));
    assert_eq!(
        category(fixture.append(first, None, &["no epoch"]).await),
        Some(Category::Conflict)
    );
    assert_eq!(
        category(fixture.append(second, Some(1), &["not the holder"]).await),
        Some(Category::Conflict)
    );
    fixture.append(first, Some(1), &["held"]).await?;

    let taken = fixture.claim(second, None).await?;
    assert_eq!(taken.epoch, 2);
    assert_eq!(
        category(fixture.append(first, Some(1), &["stale"]).await),
        Some(Category::Conflict)
    );
    let release = Call::Release {
        writer: second,
        request_id: RequestId::new(),
        epoch: 2,
    };
    let (released, _) = fixture.call(release, Vec::new()).await?;
    assert_eq!(released, Answer::Claimed(Claimed { epoch: 3, index: 5 }));
    assert_eq!(
        category(fixture.append(second, Some(3), &["released"]).await),
        Some(Category::Conflict)
    );
    assert_eq!(
        category(fixture.append(second, None, &["released"]).await),
        Some(Category::Conflict)
    );

    let (page, _) = fixture.read(1).await?;
    let kinds: Vec<EntryKind> = page.entries.iter().map(|entry| entry.kind).collect();
    assert_eq!(
        kinds,
        [
            EntryKind::Data,
            EntryKind::Claim,
            EntryKind::Data,
            EntryKind::Claim,
            EntryKind::Release
        ]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_retry_is_answered_from_the_window_even_after_failover() -> Result {
    let mut fixture = Fixture::create(4)?;
    fixture.settle(fixture.route.clone()).await?;
    let request_id = RequestId::new();
    let call = |body: &str| {
        (
            Call::Append {
                writer: Writer::Operator,
                request_id,
                epoch: None,
                expect_next: None,
            },
            vec![body.as_bytes().to_vec()],
        )
    };
    let (call_a, body_a) = call("a");
    let (first, _) = fixture.call(call_a.clone(), body_a.clone()).await?;
    let (again, _) = fixture.call(call_a.clone(), body_a.clone()).await?;
    assert_eq!(
        (first.clone(), again),
        (
            Answer::Appended(Appended {
                start: 1,
                end: 1,
                tail: 2,
                epoch: 0
            }),
            Answer::Appended(Appended {
                start: 1,
                end: 1,
                tail: 2,
                epoch: 0
            })
        )
    );
    let (call_b, body_b) = call("b");
    assert_eq!(
        category(fixture.call(call_b, body_b).await),
        Some(Category::Conflict)
    );

    // The sequencer's worker is lost; a new sequencer reads the window back.
    let old = fixture.route.sequencer;
    lock(&fixture.network.down).insert(old);
    let mut moved = fixture.route.clone();
    moved.generation = 2;
    moved.sequencer = fixture.nodes[1];
    moved.previous = moved.replicas.clone();
    moved.replicas = vec![fixture.nodes[1], fixture.nodes[2], fixture.nodes[3]];
    let end = fixture.settle(moved).await?;
    assert_eq!(end, 1);
    let (retried, _) = fixture.call(call_a, body_a).await?;
    assert!(matches!(
        retried,
        Answer::Appended(Appended {
            start: 1,
            end: 1,
            ..
        })
    ));
    let (page, _) = fixture.read(1).await?;
    assert_eq!(page.entries.len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_snapshot_then_a_trim_then_a_read_from_below_it() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    for value in ["1", "2", "3", "4"] {
        fixture.append(Writer::Operator, None, &[value]).await?;
    }
    assert_eq!(
        category(
            fixture
                .call(
                    Call::Trim {
                        writer: Writer::Operator,
                        request_id: RequestId::new(),
                        epoch: None,
                        through: 2,
                    },
                    Vec::new()
                )
                .await
        ),
        Some(Category::Conflict)
    );

    let request_id = RequestId::new();
    let part = |offset: u64, last: bool| Call::PutSnapshot {
        writer: Writer::Operator,
        request_id,
        epoch: None,
        index: 3,
        offset,
        last,
        objects: false,
    };
    let (answer, _) = fixture.call(part(0, false), vec![b"sum=".to_vec()]).await?;
    assert_eq!(answer, Answer::Part { offset: 4 });
    let (answer, _) = fixture.call(part(4, true), vec![b"6".to_vec()]).await?;
    let Answer::Snapshot(snapshot) = answer else {
        return Err("the snapshot was not stored".into());
    };
    assert_eq!((snapshot.index, snapshot.size_bytes), (3, 5));

    let (trimmed, _) = fixture
        .call(
            Call::Trim {
                writer: Writer::Operator,
                request_id: RequestId::new(),
                epoch: None,
                through: 3,
            },
            Vec::new(),
        )
        .await?;
    assert_eq!(trimmed, Answer::Trimmed(Trimmed { first: 4 }));
    let (page, bodies) = fixture.read(1).await?;
    assert_eq!(page.snapshot.map(|snapshot| snapshot.index), Some(3));
    assert_eq!(bodies, vec![b"4".to_vec()]);
    let (answer, bodies) = fixture
        .call(
            Call::GetSnapshot {
                index: None,
                offset: 0,
            },
            Vec::new(),
        )
        .await?;
    assert!(matches!(answer, Answer::SnapshotPart { offset: 0, .. }));
    assert_eq!(bodies, vec![b"sum=6".to_vec()]);

    // A second snapshot, of objects, is kept beside the first, which still
    // holds back the trim; a third drops the first.
    for (index, value) in [(4, "objects"), (5, "newest")] {
        if index == 5 {
            fixture.append(Writer::Operator, None, &["5"]).await?;
        }

        let (answer, _) = fixture
            .call(
                Call::PutSnapshot {
                    writer: Writer::Operator,
                    request_id: RequestId::new(),
                    epoch: None,
                    index,
                    offset: 0,
                    last: true,
                    objects: index == 4,
                },
                vec![value.as_bytes().to_vec()],
            )
            .await?;
        assert!(matches!(answer, Answer::Snapshot(_)));
        if index == 4 {
            let (trimmed, _) = fixture
                .call(
                    Call::Trim {
                        writer: Writer::Operator,
                        request_id: RequestId::new(),
                        epoch: None,
                        through: 4,
                    },
                    Vec::new(),
                )
                .await?;
            assert_eq!(trimmed, Answer::Trimmed(Trimmed { first: 4 }));
            let (answer, bodies) = fixture
                .call(
                    Call::GetSnapshot {
                        index: Some(3),
                        offset: 0,
                    },
                    Vec::new(),
                )
                .await?;
            assert!(matches!(answer, Answer::SnapshotPart { .. }));
            assert_eq!(bodies, vec![b"sum=6".to_vec()]);
        }
    }

    let (answer, _) = fixture.call(Call::Snapshots, Vec::new()).await?;
    let Answer::Snapshots { snapshots } = answer else {
        return Err("the snapshots were not listed".into());
    };
    let kept: Vec<(u64, bool)> = snapshots
        .iter()
        .map(|snapshot| (snapshot.index, snapshot.objects))
        .collect();
    assert_eq!(kept, [(4, true), (5, false)]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_retry_of_a_snapshot_waits_for_a_majority_to_hold_it() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    fixture.append(Writer::Operator, None, &["1"]).await?;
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
    for _ in 0..2 {
        assert_eq!(
            category(fixture.call(put(), state()).await),
            Some(Category::Busy)
        );
    }

    lock(&fixture.network.down).clear();
    let (answer, _) = fixture.call(put(), state()).await?;
    assert!(matches!(answer, Answer::Snapshot(_)));
    let mut holders = 0;
    for root in &fixture.roots {
        let snapshots = root.ledger(fixture.ledger).join("snapshots");
        holders += fs::read_dir(snapshots)?.count();
    }
    assert!(holders >= 2, "{holders} replicas hold the snapshot");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_restarted_worker_keeps_its_entries_and_a_removed_ledger_is_deleted() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    fixture.append(Writer::Operator, None, &["kept"]).await?;

    // The sequencer's worker restarts with what its files hold.
    let node = fixture.route.sequencer;
    let restarted = Ledgers::new(
        fixture.roots[0].clone(),
        Arc::new(Link {
            from: node,
            network: Arc::clone(&fixture.network),
        }),
        Arc::new(Keys),
    );
    lock(&fixture.network.workers).insert(node, restarted);
    let mut again = fixture.route.clone();
    again.generation = 2;
    fixture.settle(again).await?;
    let (page, bodies) = fixture.read(1).await?;
    assert_eq!(page.next, 2);
    assert_eq!(bodies, vec![b"kept".to_vec()]);

    // A ledger with no sequencer keeps its entries; one with no route at all
    // is gone.
    let directory = fixture.roots[1].ledger(fixture.ledger);
    assert!(directory.exists());
    let held = Routes {
        held_ledgers: vec![fixture.ledger],
        ..Routes::default()
    };
    let ledgers = fixture.ledgers(fixture.nodes[1])?;
    ledgers.route(fixture.nodes[1], &held)?;
    assert!(directory.exists());
    ledgers.route(fixture.nodes[1], &Routes::default())?;
    assert!(!directory.exists());
    assert_eq!(
        category(
            ledgers
                .store(fixture.ledger)
                .await
                .map(drop)
                .map_err(Into::into)
        ),
        Some(Category::Conflict)
    );
    assert!(!directory.exists());

    // It comes back empty.
    fixture.publish(&fixture.route)?;
    ledgers.store(fixture.ledger).await?;
    assert!(directory.exists());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_sequencer_that_started_too_late_is_dropped() -> Result {
    let mut fixture = Fixture::create(3)?;
    fixture.settle(fixture.route.clone()).await?;
    let (first, node) = (fixture.route.clone(), fixture.route.sequencer);
    let ledgers = fixture.ledgers(node)?;
    let late = ledgers.try_start(node, &first).await?;

    let mut moved = first.clone();
    moved.generation = 2;
    moved.sequencer = fixture.nodes[1];
    fixture.settle(moved).await?;
    ledgers.started(node, &first, late);
    assert!(lock(&ledgers.0.state).sequencing.is_empty());
    assert!(ledgers.report().is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_restarted_worker_reports_past_the_reports_it_sent_before() -> Result {
    let before = UnixMillis::now().as_ms();
    let mut fixture = Fixture::create(1)?;
    fixture.settle(fixture.route.clone()).await?;
    let ledgers = fixture.ledgers(fixture.route.sequencer)?;
    let report = ledgers.report().ok_or("nothing was reported")?;
    assert!(report.sequence >= before);
    ledgers.reported(report.sequence);
    let next = ledgers.report().ok_or("nothing was reported")?;
    assert_eq!(next.sequence, report.sequence + 1);
    Ok(())
}

// The limits in the route: a batch over its bytes is malformed, appends past
// the rate wait, and a full project or ledger refuses appends while reads go
// on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_the_route_limits_batches_the_rate_and_storage() -> Result {
    let mut fixture = Fixture::create(1)?;
    let mut route = fixture.route.clone();
    route.batch_bytes = 8;
    route.append_rate = 2;
    fixture.settle(route).await?;
    assert_eq!(
        category(fixture.append(Writer::Operator, None, &["123456789"]).await),
        Some(Category::InvalidInput)
    );
    fixture.append(Writer::Operator, None, &["one"]).await?;
    fixture.append(Writer::Operator, None, &["two"]).await?;
    assert_eq!(
        category(fixture.append(Writer::Operator, None, &["three"]).await),
        Some(Category::QuotaExceeded)
    );

    fixture.route.storage_full = true;
    fixture.publish(&fixture.route.clone())?;
    assert_eq!(
        category(fixture.append(Writer::Operator, None, &["full"]).await),
        Some(Category::StorageFull)
    );
    let (page, _) = fixture.read(1).await?;
    assert_eq!(page.entries.len(), 2);

    fixture.route.storage_full = false;
    fixture.route.max_bytes = 1;
    fixture.publish(&fixture.route.clone())?;
    assert_eq!(
        category(fixture.append(Writer::Operator, None, &["big"]).await),
        Some(Category::StorageFull)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_a_fork_starts_from_a_snapshot_and_takes_only_its_copy_until_done() -> Result {
    let mut fixture = Fixture::create(3)?;
    let mut copying = fixture.route.clone();
    copying.copying = true;
    fixture.settle(copying).await?;
    assert_eq!(
        category(fixture.append(Writer::Operator, None, &["x"]).await),
        Some(Category::Busy)
    );

    let holder = Writer::Attempt {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    };
    let import = |offset: u64, last: bool| Call::ImportSnapshot {
        index: 5,
        offset,
        last,
        epoch: 2,
        holder: Some(holder),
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
    assert_eq!(snapshot.holder, Some(holder));

    let header = |index: u64| EntryHeader {
        index,
        generation: 9,
        epoch: 2,
        kind: EntryKind::Data,
        writer: holder,
        request_id: RequestId::new(),
        committed_at: UnixMillis::from_ms(1),
        size_bytes: 1,
    };
    let entries = Call::ImportEntries {
        entries: vec![header(6), header(7)],
    };
    let bodies = vec![b"6".to_vec(), b"7".to_vec()];
    let (answer, _) = fixture.call(entries.clone(), bodies.clone()).await?;
    assert!(matches!(
        answer,
        Answer::Appended(Appended {
            start: 6,
            end: 7,
            epoch: 2,
            ..
        })
    ));
    // A retry that went in already is refused: the copy goes on from the
    // fork's tail.
    assert_eq!(
        category(fixture.call(entries, bodies).await),
        Some(Category::Conflict)
    );
    let finish = Call::FinishImport {
        request_id: RequestId::new(),
    };
    let (answer, _) = fixture.call(finish, Vec::new()).await?;
    assert_eq!(answer, Answer::Claimed(Claimed { epoch: 3, index: 8 }));

    // The copy is done: the fork takes every call, and no more imports.
    let mut done = fixture.route.clone();
    done.copying = false;
    fixture.publish(&done)?;
    fixture.route = done;
    let (page, bodies) = fixture.read(1).await?;
    assert_eq!(page.snapshot.map(|snapshot| snapshot.index), Some(5));
    let read: Vec<(u64, EntryKind, Writer)> = page
        .entries
        .iter()
        .map(|entry| (entry.index, entry.kind, entry.writer))
        .collect();
    assert_eq!(
        read,
        [
            (6, EntryKind::Data, holder),
            (7, EntryKind::Data, holder),
            (8, EntryKind::Release, Writer::Operator),
        ]
    );
    assert_eq!(bodies[..2], [b"6".to_vec(), b"7".to_vec()]);
    assert_eq!(fixture.claim(Writer::Operator, Some(9)).await?.epoch, 4);
    assert_eq!(
        category(fixture.call(import(0, true), vec![b"x".to_vec()]).await),
        Some(Category::Conflict)
    );
    Ok(())
}

// Fails every send, after it names the worker it went to.
struct Recorder;

impl Peers<Request, Reply> for Recorder {
    fn send(&self, _node: NodeId, _request: Request) -> Sending<'_, Reply> {
        Box::pin(async { Err(Error::not_found("the recorder only answers this")) })
    }
}

#[tokio::test]
async fn test_a_replica_fault_keeps_sends_from_its_worker_until_it_ends() -> Result {
    let fixture = Fixture::create(3)?;
    let (cut, other) = (fixture.nodes[1], fixture.nodes[2]);
    let ledgers = fixture.ledgers(fixture.nodes[0])?;
    let faulted = |ends_at| LedgerRoute {
        // The older delay doesn't hide the partition.
        faults: [Some(10), None]
            .map(|delay_ms| ReplicaFault {
                fault: FaultId::new(),
                ends_at,
                node: cut,
                delay_ms,
            })
            .into(),
        ..fixture.route.clone()
    };
    let peers = FaultedPeers {
        peers: Arc::new(Recorder),
        inner: Arc::downgrade(&ledgers.0),
        ledger: fixture.ledger,
    };
    let request = || Request::Fetch {
        log: log_name(fixture.ledger),
        generation: 1,
        from: 1,
    };
    let category = |sent: Result<Reply, Error>| sent.err().map(|error| error.category());

    let routes = |route: LedgerRoute| Routes {
        ledgers: vec![route],
        ..Routes::default()
    };
    ledgers.route(
        fixture.nodes[0],
        &routes(faulted(UnixMillis::now().after(60_000))),
    )?;
    assert_eq!(
        category(peers.send(cut, request()).await),
        Some(Category::Busy)
    );
    assert_eq!(
        category(peers.send(other, request()).await),
        Some(Category::NotFound)
    );

    ledgers.route(fixture.nodes[0], &routes(faulted(UnixMillis::from_ms(0))))?;
    assert_eq!(
        category(peers.send(cut, request()).await),
        Some(Category::NotFound)
    );
    Ok(())
}
