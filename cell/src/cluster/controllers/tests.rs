use std::{net::SocketAddr, time::Duration};

use super::*;
use crate::{
    cluster::Service,
    domain::RequestId,
    ledger::{AppendRequest, Query, Spec, Writer},
    store::ControllerStore,
};
use serde_json::json;

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn address() -> io::Result<SocketAddr> {
    std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()
}

/// One controller as the daemon runs it: its store and its cluster service.
struct Controller {
    root: tempfile::TempDir,
    store: Option<ControllerStore>,
    service: Service,
}

impl Controller {
    fn store(&self) -> Result<&ControllerStore> {
        Ok(self.store.as_ref().ok_or("controller is stopped")?)
    }

    async fn stop(&mut self) {
        self.service.shutdown().await;
        self.store = None;
    }
}

async fn first() -> Result<Controller> {
    let root = tempfile::tempdir()?;
    let store = ControllerStore::open(&root.path().join("controller.db"))?;
    let service = Service::default();
    service
        .initialize(
            root.path(),
            NodeId::new(),
            Endpoint::try_from(address()?)?,
            ControlTransport::Tcp,
        )
        .await?;
    Ok(Controller {
        root,
        store: Some(store),
        service,
    })
}

async fn join(leader: &Controller) -> Result<Controller> {
    let grant = leader
        .service
        .token(leader.root.path().to_owned(), Role::Controller, 600)
        .await?;
    let root = tempfile::tempdir()?;
    let node = NodeId::new();
    join_cluster(root.path(), &grant, node, address()?).await?;
    let store = ControllerStore::open(&root.path().join("controller.db"))?;
    let service = Service::default();
    service.resume(root.path(), node).await?;
    Ok(Controller {
        root,
        store: Some(store),
        service,
    })
}

async fn wait(mut probe: impl FnMut() -> Result<bool>) -> Result {
    for _ in 0..300 {
        if probe()? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Err("condition was not reached within 15 seconds".into())
}

fn append(store: &mut ControllerStore, data: serde_json::Value) -> Result<u64> {
    let ledger = store.ledger("tasks")?.id;
    let request = AppendRequest {
        request_id: RequestId::new(),
        data,
        expected_next: None,
        lease: None,
    };
    Ok(store
        .append_ledger(ledger, Writer::Operator, &request, 1)?
        .index)
}

fn entries(store: &ControllerStore) -> Result<Vec<serde_json::Value>> {
    let ledger = store.ledger("tasks")?.id;
    Ok(store
        .read_ledger(ledger, Query::default())?
        .entries
        .into_iter()
        .map(|entry| entry.data)
        .collect())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_controllers_replicate_and_keep_accepting_changes_after_the_leader_stops() -> Result {
    let mut a = first().await?;
    a.store.as_mut().ok_or("stopped")?.create_ledger(
        RequestId::new(),
        Spec {
            name: "tasks".into(),
            limits: Default::default(),
        },
    )?;
    let mut b = join(&a).await?;
    let mut c = join(&a).await?;
    // The leader's daemon promotes caught-up learners on every tick.
    wait(|| {
        a.store()?.promote_controllers()?;
        Ok(a.store()?.controllers().voters == [1, 2, 3])
    })
    .await?;
    assert_eq!(append(a.store.as_mut().ok_or("stopped")?, json!("one"))?, 1);
    for follower in [&b, &c] {
        wait(|| Ok(entries(follower.store()?).is_ok_and(|e| e == [json!("one")]))).await?;
        // Followers refuse changes instead of diverging.
        assert!(!follower.store()?.is_leader());
    }

    a.stop().await;
    wait(|| Ok(b.store()?.is_leader() || c.store()?.is_leader())).await?;
    let (leader, follower) = if b.store()?.is_leader() {
        (&mut b, &c)
    } else {
        (&mut c, &b)
    };
    assert!(leader.store()?.controllers().term > 1);
    assert_eq!(
        append(leader.store.as_mut().ok_or("stopped")?, json!("two"))?,
        2
    );
    wait(|| Ok(entries(follower.store()?).is_ok_and(|e| e == [json!("one"), json!("two")])))
        .await?;

    // The old leader restarts from its own state and rejoins as a follower.
    let store = ControllerStore::open(&a.root.path().join("controller.db"))?;
    a.store = Some(store);
    let node = Identity::clone(&private_read::<Identity>(
        &a.root.path().join("cluster/identity.json"),
    )?)
    .info
    .controller_node;
    a.service.resume(a.root.path(), node).await?;
    wait(|| Ok(entries(a.store()?).is_ok_and(|e| e.len() == 2))).await?;
    assert!(!a.store()?.is_leader());
    for controller in [&mut a, &mut b, &mut c] {
        controller.stop().await;
    }
    Ok(())
}
