use std::{fs, io::Read as _, num::NonZeroU16};

use capsid_core::{Category, testing::Result};
use capsid_identity::{CERT_TTL, Identity, Signatory, testing::certify};
use capsid_model::{
    NodeId,
    durable::Limits,
    private_network::{Endpoint, Fencing},
};
use capsid_protocol::durable::Page;
use capsid_quorum::Sending;

use super::*;

const SHARDS: u16 = 4;

// Workers that reach each other's `Shards` directly, through the encoded
// messages, unless a test took one down, and check vouchers against the
// cluster's CA.
struct Network {
    identity: Identity,

    workers: Mutex<BTreeMap<NodeId, Shards>>,

    down: Mutex<BTreeSet<NodeId>>,
}

struct Link {
    from: NodeId,

    network: Arc<Network>,
}

impl Peers<Message, Reply> for Link {
    fn send(&self, node: NodeId, message: Message) -> Sending<'_, Reply> {
        Box::pin(async move {
            if lock(&self.network.down).contains(&node) {
                return Err(Error::busy(format!("worker {node} is down")));
            }

            let target = lock(&self.network.workers)
                .get(&node)
                .cloned()
                .ok_or_else(|| Error::not_found("no such worker"))?;
            let (from, encoded) = (self.from, message.encode()?);
            let cluster = self.network.identity.info.clone();
            let reply = task::spawn_blocking(move || {
                let Message { request, voucher } = Message::decode(&encoded)?;
                let seat = voucher
                    .map(|voucher| voucher.open(&cluster, Some(from), UnixMillis::now()))
                    .transpose()?;
                let seat = seat.map(|opened| opened.grant);
                target.serve(from, &request, seat.as_ref())?.encode()
            })
            .await??;
            Reply::decode(&reply)
        })
    }
}

struct Worker {
    root: StateRoot,

    node: NodeId,

    shards: Shards,
}

struct Fixture {
    _directory: tempfile::TempDir,

    network: Arc<Network>,

    workers: Vec<Worker>,

    caller: Caller,

    route: DurableRoute,

    signatory: Signatory,

    // The seats of each worker, by its index.
    seats: Vec<(usize, Seat)>,
}

impl Fixture {
    fn shards(&self) -> &Shards {
        &self.workers[0].shards
    }

    // Sends every worker the route and its seats, as its routes from the
    // leader.
    fn route(&mut self, route: DurableRoute) -> Result {
        for (index, worker) in self.workers.iter().enumerate() {
            let seats: Vec<Seat> = self
                .seats
                .iter()
                .filter(|(at, _)| *at == index)
                .map(|(_, seat)| seat.clone())
                .collect();
            let vouchers = seats
                .iter()
                .map(|seat| Ok((seat.instance, self.voucher(worker.node, seat)?)))
                .collect::<Result<_>>()?;
            let routes = Routes {
                durables: vec![route.clone()],
                seats,
                ..Routes::default()
            };
            worker.shards.route(worker.node, &routes, &vouchers)?;
        }
        self.route = route;
        Ok(())
    }

    fn voucher(&self, node: NodeId, seat: &Seat) -> Result<Voucher> {
        let now = UnixMillis::now();
        Ok(self
            .signatory
            .sign_once(KeySeat::of(seat), vec![node], now, CERT_TTL)?)
    }

    // Tells a worker that it runs the key's sandbox, in place of one it ran
    // before.
    fn seat(&mut self, index: usize, seat: &Seat) -> Result {
        self.seats
            .retain(|(at, old)| *at != index || old.key != seat.key);
        self.seats.push((index, seat.clone()));
        self.route(self.route.clone())
    }

    fn down(&self, index: usize, down: bool) {
        let node = self.workers[index].node;
        let mut set = lock(&self.network.down);
        if down {
            set.insert(node);
        } else {
            set.remove(&node);
        }
    }

    // Reads through the worker's own lock when it keeps the shard: a store
    // opened beside it would finish, and delete, the pending commit the
    // worker is applying in the background.
    fn version(&self, index: usize, key: &str) -> Result<Option<Version>> {
        let (worker, name) = (&self.workers[index], object_name(key));
        match worker
            .shards
            .with_store(self.route.class, 1, |store| store.version(&name))
        {
            Err(error) if error.category() == Category::Conflict => {
                let store = ShardStore::open(&worker.root, self.route.class, 1)?;
                Ok(store.version(&name)?)
            }
            held => Ok(held?),
        }
    }

    // A commit returns at a majority, so the last replica may still be
    // applying it, or catching up from a whole copy. The number of a
    // sandbox's claim comes from the clock, so `expected` leaves it out.
    async fn settled(&self, index: usize, key: &str, expected: Option<Version>) -> Result {
        let reached = poll_until_async(CATCH_UP_TIMEOUT, CATCH_UP_INTERVAL, || async {
            let held = self.version(index, key)?;
            let held = held.map(|version| Version {
                claim: 0,
                ..version
            });
            Result::<_>::Ok((held == expected).then_some(()))
        })
        .await?;
        reached.ok_or_else(|| format!("replica {index} did not reach {expected:?}").into())
    }
}

const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(5);

const CATCH_UP_INTERVAL: Duration = Duration::from_millis(10);

fn key_in(shard: u16) -> Result<String> {
    (0..1000)
        .map(|index| format!("key-{index}"))
        .find(|key| shard_of(key, SHARDS) == shard)
        .ok_or_else(|| "no key in the shard".into())
}

// A network of a new cluster, with the certificate of its controller.
fn network() -> Result<(Arc<Network>, Signatory)> {
    let signatory = Signatory::default();
    let network = Network {
        identity: certify(&signatory, UnixMillis::now())?,
        workers: Mutex::default(),
        down: Mutex::default(),
    };
    Ok((Arc::new(network), signatory))
}

// `count` workers, the first of which runs the shard's owner, and all of
// which keep its replicas.
fn fixture(count: usize) -> Result<Fixture> {
    let directory = tempfile::tempdir()?;
    let (network, signatory) = network()?;
    let mut workers = Vec::new();
    for index in 0..count {
        let root = StateRoot::new(directory.path().join(format!("worker-{index}")));
        fs::create_dir(&*root)?;
        let node = NodeId::new();
        let link = Arc::new(Link {
            from: node,
            network: Arc::clone(&network),
        });
        let shards = Shards::new(root.clone(), link);
        shards.contacted(Instant::now());
        lock(&network.workers).insert(node, shards.clone());
        workers.push(Worker { root, node, shards });
    }

    let caller = Caller {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        project: ProjectId::DEFAULT,
    };
    let route = DurableRoute {
        class: DurableClassId::new(),
        project: caller.project,
        shard: 1,
        shards: SHARDS,
        generation: 2,
        owner: Some(Endpoint {
            instance: caller.instance,
            attempt: caller.attempt,
            node: workers[0].node,
        }),
        replicas: workers.iter().map(|worker| worker.node).collect(),
        previous: Vec::new(),
        lost: false,
        clients: Vec::new(),
        storage_mib: 1,
        call_only: false,
        fencing: Fencing::Shard,
        storage_full: false,
    };
    let mut fixture = Fixture {
        _directory: directory,
        network,
        workers,
        caller,
        route: route.clone(),
        signatory,
        seats: Vec::new(),
    };
    fixture.route(route)?;
    Ok(fixture)
}

fn commit(route: &DurableRoute, key: &str, sequence: u64) -> Commit {
    Commit {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        key: key.to_owned(),
        sequence,
        page_size: 4096,
        size_pages: 1,
        pages: vec![Page {
            number: 1,
            data: vec![u8::try_from(sequence % 256).unwrap_or_default(); 4096],
        }],
        alarm_at: None,
    }
}

fn call(route: &DurableRoute, key: &str) -> ObjectCall {
    ObjectCall {
        class: route.class,
        key: key.to_owned(),
        shard: route.shard,
        generation: route.generation,
    }
}

fn conflict<T>(result: Result<T, Error>) -> bool {
    result.is_err_and(|error| error.category() == Category::Conflict)
}

async fn read(shards: &Shards, caller: Caller, route: &DurableRoute, key: &str) -> Result<Vec<u8>> {
    let mut stored = shards
        .read(caller, call(route, key))
        .await?
        .ok_or("no database")?;
    let mut data = Vec::new();
    stored.file.read_to_end(&mut data)?;
    Ok(data)
}

#[tokio::test]
async fn test_nothing_is_served_before_the_worker_reaches_its_controller() -> Result {
    let directory = tempfile::tempdir()?;
    let root = StateRoot::new(directory.path().join("state"));
    fs::create_dir(&*root)?;
    let shards = Shards::new(
        root,
        Arc::new(Link {
            from: NodeId::new(),
            network: network()?.0,
        }),
    );
    let refused = shards.lease().err().ok_or("a lease held without contact")?;
    assert_eq!(refused.category(), Category::Busy);

    let expired = Instant::now()
        .checked_sub(OWNER_LEASE_TTL + Duration::from_secs(1))
        .ok_or("no instant before the lease")?;
    shards.contacted(expired);
    assert!(shards.lease().is_err());

    shards.contacted(Instant::now());
    // An older contact does not shorten the lease.
    shards.contacted(expired);
    shards.lease()?;
    Ok(())
}

#[tokio::test]
async fn test_only_the_owner_at_the_current_generation_commits_and_reads() -> Result {
    let fixture = fixture(1)?;
    let (shards, route, caller) = (fixture.shards(), &fixture.route, fixture.caller);
    let key = key_in(1)?;
    assert!(shards.read(caller, call(route, &key)).await?.is_none());
    shards.commit(caller, commit(route, &key, 1)).await?;
    assert_eq!(read(shards, caller, route, &key).await?, vec![1; 4096]);

    let other = Caller {
        attempt: AttemptId::new(),
        ..caller
    };
    assert!(conflict(shards.commit(other, commit(route, &key, 2)).await));
    let foreign = Caller {
        project: ProjectId::new(),
        ..caller
    };
    assert!(conflict(shards.read(foreign, call(route, &key)).await));

    let mut stale = commit(route, &key, 2);
    stale.generation = 1;
    assert!(conflict(shards.commit(caller, stale).await));
    let ahead = ObjectCall {
        generation: 3,
        ..call(route, &key)
    };
    assert!(conflict(shards.read(caller, ahead).await));

    // A commit applied once is not applied again, and one may not skip.
    assert!(conflict(
        shards.commit(caller, commit(route, &key, 1)).await
    ));
    assert!(conflict(
        shards.commit(caller, commit(route, &key, 3)).await
    ));

    let elsewhere = key_in(2)?;
    assert!(conflict(
        shards.commit(caller, commit(route, &elsewhere, 1)).await
    ));
    let mut unrouted = commit(route, &key_in(0)?, 1);
    unrouted.shard = 0;
    assert!(conflict(shards.commit(caller, unrouted).await));

    // The class's storage limit is 1 MiB.
    let mut large = commit(route, &key, 2);
    large.size_pages = 257;
    let full = shards
        .commit(caller, large)
        .await
        .err()
        .ok_or("a database past the limit was accepted")?;
    assert_eq!(full.category(), Category::StorageFull);
    Ok(())
}

#[tokio::test]
async fn test_a_caller_finds_the_route_of_a_keys_shard_in_its_own_project() -> Result {
    let fixture = fixture(1)?;
    let route = &fixture.route;
    let key = key_in(1)?;
    assert_eq!(
        fixture.shards().calling(route.project, route.class, &key)?,
        *route
    );
    // The worker has no route to the shard of this key.
    assert!(
        fixture
            .shards()
            .calling(route.project, route.class, &key_in(2)?)
            .is_err()
    );
    assert!(
        fixture
            .shards()
            .calling(ProjectId::new(), route.class, &key)
            .is_err()
    );
    assert!(
        fixture
            .shards()
            .calling(route.project, DurableClassId::new(), &key)
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn test_a_commit_is_acknowledged_at_two_of_three_replicas() -> Result {
    let fixture = fixture(3)?;
    let (shards, route, caller) = (fixture.shards(), &fixture.route, fixture.caller);
    let key = key_in(1)?;
    shards.commit(caller, commit(route, &key, 1)).await?;
    let first = Some(Version {
        generation: 2,
        claim: 0,
        sequence: 1,
    });
    for index in 0..3 {
        fixture.settled(index, &key, first).await?;
    }

    // With one replica down, two still acknowledge.
    fixture.down(2, true);
    shards.commit(caller, commit(route, &key, 2)).await?;
    shards.commit(caller, commit(route, &key, 3)).await?;
    assert_eq!(fixture.version(2, &key)?, first);

    // With two down, a commit is not durable; it stays only here, and the
    // guest resets the object.
    fixture.down(1, true);
    let short = shards
        .commit(caller, commit(route, &key, 4))
        .await
        .err()
        .ok_or("a commit was acknowledged by one of three replicas")?;
    assert_eq!(short.category(), Category::Busy);

    // The object goes on from the owner's copy, and the replicas that were
    // down catch up from a whole copy of it.
    fixture.down(1, false);
    fixture.down(2, false);
    shards.commit(caller, commit(route, &key, 5)).await?;
    let last = Some(Version {
        generation: 2,
        claim: 0,
        sequence: 5,
    });
    for index in 0..3 {
        fixture.settled(index, &key, last).await?;
    }
    assert_eq!(read(shards, caller, route, &key).await?, vec![5; 4096]);
    Ok(())
}

#[tokio::test]
async fn test_a_new_owner_claims_the_newest_copies_and_fences_the_old() -> Result {
    let mut fixture = fixture(3)?;
    let caller = fixture.caller;
    let old = fixture.route.clone();
    let key = key_in(1)?;
    // The second worker misses the last two commits.
    fixture
        .shards()
        .commit(caller, commit(&old, &key, 1))
        .await?;
    fixture.down(1, true);
    for sequence in 2..=3 {
        fixture
            .shards()
            .commit(caller, commit(&old, &key, sequence))
            .await?;
    }
    fixture.down(1, false);

    // The shard moves to a host on the second worker, whose copy is behind;
    // the first worker's routes don't know yet.
    let host = Caller {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        ..caller
    };
    let new = DurableRoute {
        generation: 3,
        owner: Some(Endpoint {
            instance: host.instance,
            attempt: host.attempt,
            node: fixture.workers[1].node,
        }),
        replicas: vec![
            fixture.workers[1].node,
            fixture.workers[0].node,
            fixture.workers[2].node,
        ],
        ..old.clone()
    };
    let moved = Routes {
        durables: vec![new.clone()],
        ..Routes::default()
    };
    fixture.workers[1]
        .shards
        .route(fixture.workers[1].node, &moved, &BTreeMap::new())?;
    fixture.workers[2]
        .shards
        .route(fixture.workers[2].node, &moved, &BTreeMap::new())?;
    fixture.down(0, true);
    let shards = fixture.workers[1].shards.clone();
    assert_eq!(read(&shards, host, &new, &key).await?, vec![3; 4096]);

    // The old owner's next commit stays its own.
    fixture.down(0, false);
    let fenced = fixture
        .shards()
        .commit(caller, commit(&old, &key, 4))
        .await
        .err()
        .ok_or("the old owner's commit was acknowledged")?;
    assert_eq!(fenced.category(), Category::Conflict);

    fixture.route(new.clone())?;
    shards.commit(host, commit(&new, &key, 4)).await?;
    assert_eq!(read(&shards, host, &new, &key).await?, vec![4; 4096]);
    let last = Some(Version {
        generation: 3,
        claim: 0,
        sequence: 4,
    });
    for index in 0..3 {
        fixture.settled(index, &key, last).await?;
    }
    Ok(())
}

fn seat(route: &DurableRoute, key: &str, generation: u64, since: u64) -> Seat {
    Seat {
        class: route.class,
        project: route.project,
        key: key.to_owned(),
        instance: InstanceId::new(),
        generation,
        since,
        port: NonZeroU16::MIN,
        serial: false,
        shard: Some(route.shard),
        clients: Vec::new(),
        limits: Limits::default(),
    }
}

fn written(seat: &Seat, sequence: u64, byte: u8) -> Commit {
    Commit {
        class: seat.class,
        shard: route_shard(seat),
        generation: seat.generation,
        key: seat.key.clone(),
        sequence,
        page_size: 4096,
        size_pages: 1,
        pages: vec![Page {
            number: 1,
            data: vec![byte; 4096],
        }],
        alarm_at: None,
    }
}

fn route_shard(seat: &Seat) -> u16 {
    seat.shard.unwrap_or_default()
}

// Workers 0 to 2 keep a key-fenced shard. The key's first sandbox runs on
// worker 3, which keeps none of it, and its second on worker 2.
#[tokio::test]
async fn test_a_keys_sandbox_commits_from_any_worker_and_fences_the_one_before() -> Result {
    let mut fixture = fixture(4)?;
    let key = key_in(1)?;
    let route = DurableRoute {
        owner: None,
        replicas: fixture.workers[..3]
            .iter()
            .map(|worker| worker.node)
            .collect(),
        fencing: Fencing::Key,
        ..fixture.route.clone()
    };
    fixture.route(route.clone())?;
    let (third, fourth) = (
        fixture.workers[2].shards.clone(),
        fixture.workers[3].shards.clone(),
    );

    let first = seat(&route, &key, 1, 1);
    fixture.seat(3, &first)?;
    let loaded = fourth.object(&first).await?;
    assert!(loaded.file.is_none());
    assert_eq!(loaded.sequence, 0);
    fourth.commit_object(&first, written(&first, 1, 1)).await?;
    fourth.commit_object(&first, written(&first, 2, 2)).await?;
    // A commit names its own key, at its sandbox's generation, in order.
    let mut other = written(&first, 3, 3);
    other.generation = 2;
    assert_eq!(
        fourth
            .commit_object(&first, other)
            .await
            .err()
            .ok_or("a commit at another generation was taken")?
            .category(),
        Category::PermissionDenied
    );
    assert!(conflict(
        fourth.commit_object(&first, written(&first, 4, 4)).await
    ));

    // The second sandbox starts from the last acknowledged commit.
    let second = seat(&route, &key, 2, 1);
    fixture.seat(2, &second)?;
    let loaded = third.object(&second).await?;
    let file = loaded.file.ok_or("the second sandbox found nothing")?;
    assert_eq!(file.object.version.sequence, 2);
    assert_eq!(file.data, vec![2; 4096]);
    assert_eq!(loaded.sequence, 2);

    // The first is fenced, whatever its worker believes.
    assert!(conflict(
        fourth.commit_object(&first, written(&first, 3, 9)).await
    ));
    third.commit_object(&second, written(&second, 3, 3)).await?;
    let expected = Some(Version {
        generation: 2,
        claim: 0,
        sequence: 3,
    });
    for index in 0..3 {
        fixture.settled(index, &key, expected).await?;
    }

    // A key made again after its removal starts empty, past what the
    // removed one stored.
    let again = seat(&route, &key, 3, 3);
    fixture.seat(3, &again)?;
    let loaded = fourth.object(&again).await?;
    assert!(loaded.file.is_none());
    assert_eq!(loaded.sequence, 3);
    fourth.commit_object(&again, written(&again, 4, 7)).await?;
    let last = seat(&route, &key, 4, 3);
    fixture.seat(2, &last)?;
    let loaded = third.object(&last).await?;
    assert_eq!(
        loaded.file.ok_or("the new life's commit is gone")?.data,
        vec![7; 4096]
    );
    Ok(())
}

// What a worker that was taken over can try on a key-fenced shard: a claim, a
// commit, and a read of a key whose sandbox isn't there.
#[tokio::test]
async fn test_only_the_worker_of_a_keys_seat_reaches_its_object() -> Result {
    let mut fixture = fixture(4)?;
    let key = key_in(1)?;
    let route = DurableRoute {
        owner: None,
        replicas: fixture.workers[..3]
            .iter()
            .map(|worker| worker.node)
            .collect(),
        fencing: Fencing::Key,
        ..fixture.route.clone()
    };
    fixture.route(route.clone())?;
    let (first, second) = (seat(&route, &key, 1, 1), seat(&route, &key, 2, 1));
    fixture.seat(3, &first)?;
    let (replica, sender) = (&fixture.workers[1], &fixture.workers[3]);
    sender.shards.object(&first).await?;
    sender
        .shards
        .commit_object(&first, written(&first, 1, 1))
        .await?;

    let claim = |generation| Request::Claim {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        object: Some(ObjectClaim {
            key: key.clone(),
            writer: Writer {
                generation,
                claim: 1,
            },
        }),
    };
    let apply = Request::Apply {
        generation: route.generation,
        claim: u64::MAX,
        base: None,
        commit: Arc::new(written(&first, 2, 9)),
    };
    let fetch = Request::Fetch {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        name: object_name(&key),
    };
    let ask = |request: &Request, seat: Option<&KeySeat>| {
        replica.shards.serve(sender.node, request, seat)
    };
    let denied = |request: &Request, seat: Option<&KeySeat>| {
        ask(request, seat).is_err_and(|error| error.category() == Category::PermissionDenied)
    };
    let own = KeySeat::of(&first);
    let Reply::Fetched { copy: Some(file) } = ask(&fetch, Some(&own))? else {
        return Err("the replica has no copy of the key's object".into());
    };
    let others = [
        KeySeat {
            key: "another".to_owned(),
            ..own.clone()
        },
        KeySeat {
            project: ProjectId::new(),
            ..own.clone()
        },
        KeySeat {
            class: DurableClassId::new(),
            ..own.clone()
        },
    ];
    for request in [&claim(1), &apply, &fetch] {
        assert!(denied(request, None));
        for other in &others {
            assert!(denied(request, Some(other)));
        }
    }

    // Its own seat is no way to a newer generation of the key.
    assert!(denied(&claim(2), Some(&own)));
    let install = |writer, version| Request::Install {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        name: object_name(&key),
        writer,
        copy: Arc::new(ObjectFile {
            object: Object {
                version,
                ..file.object.clone()
            },
            data: file.data.clone(),
        }),
    };
    let newer = Version {
        generation: 2,
        ..file.object.version
    };
    assert!(denied(
        &install(Some(file.object.version.writer()), newer),
        Some(&own)
    ));

    // The keeper copies the shard only to a new replica, and there is none.
    let keeper = fixture.workers[0].node;
    let whole = Request::Claim {
        class: route.class,
        shard: route.shard,
        generation: route.generation,
        object: None,
    };
    for request in [&whole, &install(None, newer)] {
        let refused = replica.shards.serve(keeper, request, None);
        assert!(refused.is_err_and(|error| error.category() == Category::PermissionDenied));
    }

    // Once the key moved, its old seat reads nothing either.
    assert!(matches!(
        ask(&fetch, Some(&own))?,
        Reply::Fetched { copy: Some(_) }
    ));
    ask(&claim(2), Some(&KeySeat::of(&second)))?;
    for request in [&claim(1), &fetch] {
        assert_eq!(ask(request, Some(&own))?, Reply::Refused { generation: 2 });
    }
    Ok(())
}

#[tokio::test]
async fn test_calls_come_only_from_workers_that_bind_the_class() -> Result {
    let mut fixture = fixture(1)?;
    let (client, stranger, key) = (NodeId::new(), NodeId::new(), key_in(1)?);
    let route = DurableRoute {
        clients: vec![client],
        ..fixture.route.clone()
    };
    let call = call(&route, &key);
    // Before the owner's routes name it, the caller is told to try again.
    let refused = |result: Result<(), Error>| result.is_err_and(|error| error.is_busy());
    assert!(refused(fixture.shards().check_caller(client, &call)));
    fixture.route(route.clone())?;
    fixture.shards().check_caller(client, &call)?;
    assert!(refused(fixture.shards().check_caller(stranger, &call)));

    let seat = Seat {
        clients: vec![client],
        ..seat(&route, &key, 1, 1)
    };
    check_client(client, seat.class, &seat.clients)?;
    assert!(refused(check_client(stranger, seat.class, &seat.clients)));
    Ok(())
}
