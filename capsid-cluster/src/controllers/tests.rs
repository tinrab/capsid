use std::{net::SocketAddr, sync::Arc, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_protocol::TokenRequest;
use capsid_core::testing::Result;
use capsid_database::StoreError;
use capsid_host::{StateRoot, testing::free_address};
use capsid_identity::{SigningRequest, private_read};
use capsid_model::{
    NodeId, RequestId, Valid,
    ledger::{Ledger, LedgerReport, LedgerSettled, LedgerUse, SnapshotRef, Spec, Writer},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_store::{
    ControllerStore, WorkerContact,
    testing::{new_instance, spec, valid_name},
};
use tokio::time;

use super::*;
use crate::{Service, testing};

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
    let controller = Controller::start(testing::state_directory()?)?;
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
    let grant = leader
        .service()?
        .token(TokenRequest::new(Role::Controller, 600_000))
        .await?;
    let root = testing::state_directory()?;
    let node = NodeId::new();
    join_cluster(
        &StateRoot::new(root.path()),
        &grant,
        node,
        address()?,
        None,
        false,
    )
    .await?;
    let controller = Controller::start(root)?;
    controller.service()?.start(node).await?;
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

fn ledger(store: &ControllerStore) -> capsid_database::Result<Ledger> {
    store.find_ledger("tasks")
}

// Gives the ledger "tasks" its first sequencer, settles it, and has the
// sequencer report `snapshots` snapshots, the first at index 3.
fn chain(store: &mut ControllerStore, snapshots: u64) -> Result<Ledger> {
    let node = NodeId::new();
    let contact = WorkerContact {
        node,
        online: true,
        silent_ms: 0,
        labels: Default::default(),
        ingress: true,
    };
    store.assign_ledgers(UnixMillis::from_ms(1), &[contact])?;
    let assigned = ledger(store)?;
    store.settle_ledgers(
        node,
        &[LedgerSettled {
            ledger: assigned.id,
            generation: assigned.generation,
            end: 0,
        }],
        UnixMillis::now(),
    )?;
    let report = LedgerReport {
        sequence: 1,
        ledgers: vec![LedgerUse {
            ledger: assigned.id,
            generation: assigned.generation,
            first: 1,
            next: 4 + snapshots,
            epoch: 1,
            holder: Some(Writer::Operator),
            stored_bytes: 64,
            snapshots: (3..3 + snapshots)
                .map(|index| SnapshotRef {
                    index,
                    size_bytes: 10,
                    digest: ContentDigest::of(b"state"),
                    epoch: 1,
                    holder: Some(Writer::Operator),
                    objects: false,
                })
                .collect(),
            appends: 4,
            append_bytes: 40,
        }],
    };
    store.report_ledgers(node, &report, UnixMillis::from_ms(2))?;
    Ok(ledger(store)?)
}

fn create(store: &mut ControllerStore) -> Result {
    store.create_ledger(
        RequestId::new(),
        Valid::create(Spec {
            name: valid_name("tasks"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_three_controllers_keep_a_ledgers_chain_after_the_leader_stops() -> Result {
    let mut a = first().await?;
    create(a.store_mut()?)?;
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
    let expected = chain(a.store_mut()?, 1)?;
    assert_eq!(expected.segments.len(), 1);
    assert_eq!(
        expected.snapshots.last().map(|snapshot| snapshot.index),
        Some(3)
    );
    for follower in [&b, &c] {
        wait(|| Ok(ledger(follower.store()?).is_ok_and(|seen| seen == expected))).await?;
        // Followers refuse changes instead of diverging.
        assert!(!follower.store()?.is_leader());
    }

    a.stop().await;
    wait(|| Ok(b.store()?.is_leader() || c.store()?.is_leader())).await?;
    let leader = if b.store()?.is_leader() {
        &mut b
    } else {
        &mut c
    };
    assert!(leader.store()?.controllers().term > 1);
    assert_eq!(ledger(leader.store()?)?, expected);

    // The old leader restarts from its own state and rejoins as a follower.
    let mut a = Controller::start(a.root)?;
    let node = Identity::clone(&private_read::<Identity>(
        &StateRoot::new(a.root.path()).cluster().identity(),
    )?)
    .node;
    a.service()?.start(node).await?;
    // Whether it still claims its old term or already follows, it refuses
    // writes with a certain answer and never leads from its stale state.
    let refused = a
        .store_mut()?
        .remove_ledger("tasks", RequestId::new(), UnixMillis::now());
    assert!(matches!(refused, Err(StoreError::NotLeader)), "{refused:?}");
    wait(|| Ok(ledger(a.store()?).is_ok_and(|seen| seen == expected))).await?;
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

    remove_controller(&StateRoot::new(a.root.path()), a.store()?, 3)?;
    // Repeating an interrupted removal completes it without error.
    remove_controller(&StateRoot::new(a.root.path()), a.store()?, 3)?;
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
    create(a.store_mut()?)?;
    let mut b = join(&a).await?;
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2])
    })
    .await?;
    // Raft carries the whole changeset, which can exceed the 32 KiB limit
    // of member requests.
    let large = chain(a.store_mut()?, 400)?;
    wait(|| Ok(ledger(b.store()?).is_ok_and(|seen| seen == large))).await?;
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_controller_whose_host_runs_instances_takes_another_controller() -> Result {
    let mut a = first().await?;
    a.store_mut()?
        .create_instance(new_instance(RequestId::new(), spec("before")))?;
    let mut b = join(&a).await?;
    a.store_mut()?
        .create_instance(new_instance(RequestId::new(), spec("after")))?;
    wait(|| Ok(b.store()?.list_instances().is_ok_and(|all| all.len() == 2))).await?;
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_only_the_leader_takes_in_a_certificate() -> Result {
    let mut a = first().await?;
    let mut b = join(&a).await?;
    let signer = Arc::new(identity(&a)?);
    let now = UnixMillis::now();
    let mut leader = Registry::open(&a.store()?.authority(), Arc::clone(&signer))?;
    let worker = testing::enroll(&mut leader, Role::Worker, now)?.member.node;
    let unseen = leader.certificate_authority()?.sign(
        worker,
        Role::Worker,
        &SigningRequest::generate()?.csr,
        now,
        Duration::from_hours(1),
    )?;
    let [der] = capsid_identity::certificates(&unseen.certificate)?
        .try_into()
        .map_err(|_| "a member has one certificate")?;

    let authority = b.store()?.authority();
    wait(|| Ok(Registry::open_existing(&authority, Arc::clone(&signer))?.is_some())).await?;
    let mut follower = Registry::open(&authority, signer)?;
    assert!(follower.take_in(&der, now).is_err());
    leader.take_in(&der, now)?;
    let digest = &unseen.member.certificate_sha256;
    wait(|| Ok(follower.authorize(digest, now, Role::Worker).is_ok())).await?;
    drop((leader, follower, authority));
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_a_survivor_goes_on_and_the_other_controller_joins_it_again() -> Result {
    let mut a = first().await?;
    create(a.store_mut()?)?;
    let mut b = join(&a).await?;
    wait(|| Ok(b.store()?.find_ledger("tasks").is_ok())).await?;
    a.stop().await;
    b.stop().await;

    let root = StateRoot::new(b.root.path());
    let node = identity(&b)?.node;
    let kept = succession::survivor(&root)?;
    let rebuilt = succession::rebuild(&root, succession::Options::default())?;
    assert_eq!(rebuilt.node, node);
    assert_eq!(rebuilt.index, kept.last);
    assert_eq!(rebuilt.lost, [identity(&a)?.node]);
    let mut b = Controller::start(b.root)?;
    b.service()?.start(node).await?;
    wait(|| Ok(b.store()?.authority().leadership().is_leader())).await?;
    assert!(b.store()?.find_ledger("tasks").is_ok());

    // The other one meets the new era, which ends it.
    let host = identity(&a)?.node;
    let mut a = Controller::start(a.root)?;
    a.service()?.start(host).await?;
    let authority = a.store()?.authority();
    time::timeout(Duration::from_secs(15), authority.replaced()).await?;
    drop(authority);
    a.stop().await;
    let mut a = Controller {
        running: None,
        root: a.root,
    };
    let root = StateRoot::new(a.root.path());
    WorkerJournal::open(&root.worker_db())?;

    let grant = b
        .service()?
        .token(TokenRequest::new(Role::Controller, 600_000))
        .await?;
    let refused = join_cluster(&root, &grant, host, address()?, None, false).await;
    assert!(refused.is_err());
    let own = address()?;
    let joined = join_cluster(&root, &grant, host, own, None, true).await?;
    assert!(joined.replaced.is_some());
    a = Controller::start(a.root)?;
    a.service()?.start(host).await?;
    wait(|| Ok(a.store()?.find_ledger("tasks").is_ok())).await?;

    // The same credential again would take the log away from a voter.
    wait(|| {
        b.store()?.promote_controllers()?;
        Ok(b.store()?.controllers().voters.len() == 2)
    })
    .await?;
    let root = StateRoot::new(a.root.path());
    let Err(refused) = join_cluster(&root, &grant, host, own, None, true).await else {
        return Err("a voter joined again".into());
    };
    assert!(refused.to_string().contains("already"));
    for controller in [&mut a, &mut b] {
        controller.stop().await;
    }
    Ok(())
}
