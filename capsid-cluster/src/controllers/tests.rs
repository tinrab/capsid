use std::{
    net::SocketAddr,
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result, thread::JoinExt as _};
use capsid_database::StoreError;
use capsid_host::{StateRoot, testing::free_address};
use capsid_model::{
    InstanceSpec, LeaseToken, RequestId, Valid,
    ledger::{AppendRequest, LeaseRequest, Query, Spec, Writer},
    time::UnixMillis,
};
use capsid_store::{ControllerStore, NewInstance, testing::valid_name};
use serde_json::json;
use tokio::time;

use super::*;
use crate::{Service, conversion::to_u32};

fn address() -> Result<SocketAddr> {
    Ok(free_address()?)
}

// A controller's running parts; `stop` drops them all so the state directory
// can start again.
struct Running {
    service: Service,
    store: ControllerStore,
    connections: Arc<ControllerConnections>,
}

struct Controller {
    running: Option<Running>,
    root: tempfile::TempDir,
}

impl Controller {
    fn start(root: tempfile::TempDir) -> Result<Self> {
        let connections = Arc::new(ControllerConnections::new(&StateRoot::new(root.path())));
        let authority = Authority::start(
            &StateRoot::new(root.path()).controller_db(),
            RaftPeers(Arc::clone(&connections)),
        )?;
        let running = Running {
            service: Service::new(StateRoot::new(root.path()), authority.clone()),
            store: ControllerStore::open(&authority)?,
            connections,
        };
        Ok(Self {
            running: Some(running),
            root,
        })
    }

    fn running(&self) -> Result<&Running> {
        Ok(self.running.as_ref().ok_or("controller is stopped")?)
    }

    fn store(&self) -> Result<&ControllerStore> {
        Ok(&self.running()?.store)
    }

    fn store_mut(&mut self) -> Result<&mut ControllerStore> {
        Ok(&mut self.running.as_mut().ok_or("controller is stopped")?.store)
    }

    fn service(&self) -> Result<&Service> {
        Ok(&self.running()?.service)
    }

    async fn stop(&mut self) {
        if let Some(running) = self.running.take() {
            running.service.shutdown().await;
        }
    }
}

async fn first() -> Result<Controller> {
    let controller = Controller::start(tempfile::tempdir()?)?;
    controller
        .service()?
        .initialize(
            NodeId::new(),
            Endpoint::try_from(address()?)?,
            ControlTransport::Tcp,
        )
        .await?;
    Ok(controller)
}

async fn join(leader: &Controller) -> Result<Controller> {
    let grant = leader.service()?.token(Role::Controller, 600).await?;
    let root = tempfile::tempdir()?;
    let node = NodeId::new();
    join_cluster(&StateRoot::new(root.path()), &grant, node, address()?, None).await?;
    let controller = Controller::start(root)?;
    controller.service()?.resume(node).await?;
    Ok(controller)
}

async fn wait(mut probe: impl FnMut() -> Result<bool>) -> Result {
    for _ in 0..300 {
        if probe()? {
            return Ok(());
        }
        time::sleep(Duration::from_millis(50)).await;
    }
    Err("condition was not reached within 15 seconds".into())
}

fn append(store: &mut ControllerStore, data: serde_json::Value) -> capsid_database::Result<u64> {
    let ledger = store.find_ledger("tasks")?.id;
    let request = AppendRequest {
        request_id: RequestId::new(),
        data,
        expected_next: None,
        lease: None,
    };
    Ok(store
        .append_ledger(ledger, Writer::Operator, &request, UnixMillis::from_ms(1))?
        .index)
}

fn append_leased(
    store: &mut ControllerStore,
    request_id: RequestId,
    data: serde_json::Value,
    token: Option<LeaseToken>,
) -> capsid_database::Result<u64> {
    let ledger = store.find_ledger("tasks")?.id;
    let request = AppendRequest {
        request_id,
        data,
        expected_next: None,
        lease: token,
    };
    Ok(store
        .append_ledger(ledger, Writer::Operator, &request, UnixMillis::from_ms(2))?
        .index)
}

fn entries(store: &ControllerStore) -> Result<Vec<serde_json::Value>> {
    let ledger = store.find_ledger("tasks")?.id;
    Ok(store
        .read_ledger(ledger, Query::default())?
        .entries
        .into_iter()
        .map(|entry| entry.data)
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_three_controllers_replicate_and_keep_ledger_fencing_after_the_leader_stops() -> Result
{
    let mut a = first().await?;
    a.store_mut()?.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("tasks"),
            limits: Default::default(),
        })?,
    )?;
    let mut b = join(&a).await?;
    let mut c = join(&a).await?;
    // The leader's daemon promotes caught-up learners on every tick.
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2, 3])
    })
    .await?;
    // The leader keeps one connection per follower instead of one per message.
    wait(|| Ok(a.running()?.connections.idle() == 2)).await?;
    assert_eq!(append(a.store_mut()?, json!("one"))?, 1);
    for follower in [&b, &c] {
        wait(|| Ok(entries(follower.store()?).is_ok_and(|e| e == [json!("one")]))).await?;
        // Followers refuse changes instead of diverging.
        assert!(!follower.store()?.is_leader());
    }

    // An append whose reply is lost when the leader stops, under a lease.
    let store = a.store_mut()?;
    let ledger = store.find_ledger("tasks")?.id;
    let lease = store
        .lease_ledger(
            ledger,
            Writer::Operator,
            LeaseRequest {
                ttl_ms: 600_000,
                release: false,
            },
            UnixMillis::from_ms(1),
        )?
        .ok_or("lease was not granted")?;
    let uncertain = RequestId::new();
    assert_eq!(
        append_leased(store, uncertain, json!("two"), Some(lease.token))?,
        2
    );

    a.stop().await;
    wait(|| Ok(b.store()?.is_leader() || c.store()?.is_leader())).await?;
    let (leader, follower) = if b.store()?.is_leader() {
        (&mut b, &c)
    } else {
        (&mut c, &b)
    };
    assert!(leader.store()?.controllers().term > 1);
    let store = leader.store_mut()?;
    // The retry returns the original index, and the lease still fences others.
    assert_eq!(
        append_leased(store, uncertain, json!("two"), Some(lease.token))?,
        2
    );
    assert!(append_leased(store, RequestId::new(), json!("other"), None).is_err());
    assert_eq!(
        append_leased(store, RequestId::new(), json!("three"), Some(lease.token))?,
        3
    );
    let expected = [json!("one"), json!("two"), json!("three")];
    wait(|| Ok(entries(follower.store()?).is_ok_and(|e| e == expected))).await?;

    // The old leader restarts from its own state and rejoins as a follower.
    let mut a = Controller::start(a.root)?;
    let node = Identity::clone(&private_read::<Identity>(
        &StateRoot::new(a.root.path()).cluster().identity(),
    )?)
    .node;
    a.service()?.resume(node).await?;
    // Whether it still claims its old term or already follows, it refuses
    // writes with a certain answer and never leads from its stale state.
    let refused = append_leased(
        a.store_mut()?,
        RequestId::new(),
        json!("stale"),
        Some(lease.token),
    );
    assert!(matches!(refused, Err(StoreError::NotLeader)), "{refused:?}");
    wait(|| Ok(entries(a.store()?).is_ok_and(|e| e == expected))).await?;
    assert!(!a.store()?.is_leader());
    for controller in [&mut a, &mut b, &mut c] {
        controller.stop().await;
    }
    Ok(())
}

fn identity(controller: &Controller) -> Result<Identity> {
    Ok(private_read(
        &StateRoot::new(controller.root.path()).cluster().identity(),
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_removed_controller_leaves_the_group_endpoints_and_peer_authority() -> Result {
    let mut a = first().await?;
    let mut b = join(&a).await?;
    let mut c = join(&a).await?;
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2, 3])
    })
    .await?;
    let removed = identity(&c)?.node;
    let leader = Arc::new(identity(&a)?);
    let authority = a.store()?.authority();
    assert_eq!(
        Registry::open(&authority, Arc::clone(&leader))?
            .controller_endpoints()?
            .len(),
        3
    );

    remove(&StateRoot::new(a.root.path()), a.store()?, 3)?;
    // Repeating an interrupted removal completes it without error.
    remove(&StateRoot::new(a.root.path()), a.store()?, 3)?;
    assert_eq!(a.store()?.controllers().voters, [1, 2]);
    assert_eq!(
        Registry::open(&authority, Arc::clone(&leader))?
            .controller_endpoints()?
            .len(),
        2
    );
    assert!(check_removed(&authority, &leader, removed).is_err());
    let kept = identity(&b)?.node;
    assert!(check_removed(&authority, &leader, kept).is_ok());
    drop(authority);
    for controller in [&mut a, &mut b, &mut c] {
        controller.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_change_larger_than_a_member_request_replicates() -> Result {
    let mut a = first().await?;
    a.store_mut()?.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("tasks"),
            limits: Default::default(),
        })?,
    )?;
    let mut b = join(&a).await?;
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2])
    })
    .await?;
    // Raft carries the whole changeset, which can exceed the 32 KiB limit
    // of member requests.
    let large = json!("x".repeat(48 * 1024));
    assert_eq!(append(a.store_mut()?, large.clone())?, 1);
    wait(|| Ok(entries(b.store()?).is_ok_and(|e| e == [large.clone()]))).await?;
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}

fn local_spec() -> Result<InstanceSpec> {
    Ok(serde_json::from_value(json!({
        "name": "local", "image": format!("sha256:{}", "a".repeat(64)), "argv": ["/bin/true"], "environment": {},
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32}
    }))?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_local_execution_and_more_controllers_exclude_each_other() -> Result {
    let mut a = first().await?;
    // A local instance runs on this host, which another leader cannot reach.
    a.store_mut()?
        .create_instance(NewInstance::new(RequestId::new(), local_spec()?))?;
    assert!(join(&a).await.is_err());
    a.stop().await;

    let mut a = first().await?;
    let mut b = join(&a).await?;
    let refused = a
        .store_mut()?
        .create_instance(NewInstance::new(RequestId::new(), local_spec()?));
    assert!(matches!(refused, Err(ref error) if error.category() == Category::Conflict));
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}

fn load(authority: &Authority, writers: usize, each: usize) -> Result<(Duration, Duration)> {
    let started = Instant::now();
    let threads: Vec<_> = (0..writers)
        .map(|_| {
            let authority = authority.clone();
            thread::spawn(move || -> capsid_database::Result<Duration> {
                let mut store = ControllerStore::open(&authority)?;
                let mut slowest = Duration::ZERO;
                for index in 0..each {
                    let started = Instant::now();
                    append(&mut store, json!(index))?;
                    slowest = slowest.max(started.elapsed());
                }
                Ok(slowest)
            })
        })
        .collect();
    let mut slowest = Duration::ZERO;
    for thread in threads {
        slowest = slowest.max(thread.join_named("writer")??);
    }
    Ok((started.elapsed(), slowest))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement, not a check"]
async fn test_commit_latency_with_one_and_three_controllers() -> Result {
    let (writers, each) = (8, 50);
    let mut a = first().await?;
    a.store_mut()?.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("tasks"),
            limits: Default::default(),
        })?,
    )?;
    let authority = a.store()?.authority();
    let (total, slowest) = load(&authority, writers, each)?;
    println!(
        "one controller: {} appends in {total:?} ({:?} each), slowest {slowest:?}",
        writers * each,
        total / to_u32(writers * each, "appends")?
    );
    let mut b = join(&a).await?;
    let mut c = join(&a).await?;
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2, 3])
    })
    .await?;
    let (total, slowest) = load(&authority, writers, each)?;
    println!(
        "three controllers: {} appends in {total:?} ({:?} each), slowest {slowest:?}",
        writers * each,
        total / to_u32(writers * each, "appends")?
    );
    drop(authority);
    for controller in [&mut a, &mut b, &mut c] {
        controller.stop().await;
    }
    Ok(())
}
