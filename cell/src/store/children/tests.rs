use super::*;
use crate::{
    domain::{InstanceSpec, OperationKind},
    guest::Budget,
    ledger::Binding,
};
use serde_json::json;

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

fn parent(
    store: &mut ControllerStore,
    children: Option<Budget>,
) -> std::result::Result<Instance, StoreError> {
    let spec = InstanceSpec {
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: vec![Binding {
            name: "results".into(),
            access: Access::Read,
            ledger: None,
        }],
        children,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: "coordinator".to_owned(),
        image: "image".to_owned(),
        argv: vec!["/app/run".to_owned()],
        env: Default::default(),
        process: Default::default(),
        resources: Default::default(),
    };
    Ok(store.create(RequestId::new(), spec)?.instance)
}

fn budget() -> Budget {
    Budget {
        max: 2,
        cpu: 2,
        memory: 1024,
        images: vec!["crawler:1".into()],
    }
}

fn child(name: &str) -> std::result::Result<Spec, serde_json::Error> {
    serde_json::from_value(json!({
        "name": name, "kind": "job", "image": "crawler:1", "egress": "none",
        "resources": {"cpu": 1, "memory": "256MiB", "writable": "64MiB"},
    }))
}

fn denied(result: std::result::Result<(String, Workload), StoreError>) -> bool {
    matches!(result, Err(StoreError::Io(error)) if error.kind() == io::ErrorKind::PermissionDenied)
}

#[test]
fn children_stay_within_their_parents_budget_and_replay_by_request() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    store.create_ledger(
        RequestId::new(),
        crate::ledger::Spec {
            name: "results".into(),
            limits: Default::default(),
        },
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let request = RequestId::new();
    let (name, first) = store.spawn_child(&parent, request, child("a")?)?;
    assert_eq!(name, "a");
    assert_eq!(first.name, format!("a-{}", &parent.id.to_string()[..8]));
    // A retry returns the original child without counting it again.
    assert_eq!(
        store.spawn_child(&parent, request, child("a")?)?.1.id,
        first.id
    );
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), child("a")?),
        Err(StoreError::Conflict(_))
    ));

    let mut large = child("large")?;
    large.resources.cpu = 2;
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), large),
        Err(StoreError::QuotaExceeded(_))
    ));
    let mut image = child("image")?;
    image.source = Source::Image("other:1".into());
    assert!(denied(store.spawn_child(&parent, RequestId::new(), image)));
    let mut wider = child("wider")?;
    wider.egress = crate::egress::EgressPolicy::Public;
    assert!(denied(store.spawn_child(&parent, RequestId::new(), wider)));
    let mut writer = child("writer")?;
    writer.ledgers = vec![Binding {
        name: "results".into(),
        access: Access::Append,
        ledger: None,
    }];
    assert!(denied(store.spawn_child(&parent, RequestId::new(), writer)));
    let mut published = child("published")?;
    published.placement = Placement::Cluster {
        labels: Default::default(),
    };
    assert!(denied(store.spawn_child(
        &parent,
        RequestId::new(),
        published
    )));

    store.spawn_child(&parent, RequestId::new(), child("b")?)?;
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), child("c")?),
        Err(StoreError::QuotaExceeded(_))
    ));
    let names: Vec<_> = store
        .children(parent.id)?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(
        store.child(parent.id, "b")?.name,
        format!("b-{}", &parent.id.to_string()[..8])
    );
    Ok(())
}

#[test]
fn a_sandbox_without_a_budget_cannot_start_children() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    store.create_ledger(
        RequestId::new(),
        crate::ledger::Spec {
            name: "results".into(),
            limits: Default::default(),
        },
    )?;
    let parent = parent(&mut store, None)?;
    assert!(denied(store.spawn_child(
        &parent,
        RequestId::new(),
        child("a")?
    )));
    Ok(())
}

#[test]
fn children_outlive_a_running_parent_but_not_a_stopped_one() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    store.create_ledger(
        RequestId::new(),
        crate::ledger::Spec {
            name: "results".into(),
            limits: Default::default(),
        },
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let (_, child) = store.spawn_child(&parent, RequestId::new(), child("a")?)?;
    assert!(store.orphaned_children()?.is_empty());
    store.request(parent.id, RequestId::new(), OperationKind::Stop)?;
    assert_eq!(store.orphaned_children()?, [child.id]);
    store.remove_workload(&child.id.to_string(), RequestId::new())?;
    assert!(store.orphaned_children()?.is_empty());
    Ok(())
}
