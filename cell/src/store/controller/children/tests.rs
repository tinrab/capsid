use std::num::NonZeroU64;

use cell_host::StateLayout;
use cell_model::{
    AttemptId, ChildBudget, InstanceSpec, Isolation, Name, NamedCreation, OperationKind, Runtime,
    Source, ledger::Binding, time::UnixMillis, workload::AcquisitionState,
};
use serde_json::json;

use super::*;
use crate::{
    store::NewInstance,
    testing::{Result, valid_name},
};

fn parent(
    store: &mut ControllerStore,
    children: Option<ChildBudget>,
) -> std::result::Result<Instance, StoreError> {
    parent_on(store, children, Runtime::Firecracker, Isolation::Standard)
}

fn parent_on(
    store: &mut ControllerStore,
    children: Option<ChildBudget>,
    runtime: Runtime,
    isolation: Isolation,
) -> std::result::Result<Instance, StoreError> {
    let spec = InstanceSpec {
        isolation,
        runtime,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: vec![Binding {
            name: valid_name("results"),
            access: Access::Read,
            ledger: None,
        }],
        children,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: valid_name("coordinator"),
        image: crate::testing::image_id('0'),
        argv: vec!["/app/run".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
    };
    Ok(store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance)
}

fn budget() -> ChildBudget {
    ChildBudget {
        max: 2,
        vcpus: 2,
        memory_mib: 1024,
        images: vec!["crawler:1".into()],
    }
}

fn child(name: &str) -> std::result::Result<Spec, serde_json::Error> {
    serde_json::from_value(json!({
        "name": name, "kind": "job", "image": "crawler:1", "egress": "none",
        "resources": {"vcpus": 1, "memory_mib": 256, "writable_mib": 64},
    }))
}

fn denied(result: std::result::Result<Child, StoreError>) -> bool {
    matches!(result, Err(StoreError::Denied(_)))
}

#[test]
fn test_children_stay_within_their_parents_budget_and_replay_by_request() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let request = RequestId::new();
    let Child {
        name,
        workload: first,
    } = store.spawn_child(&parent, request, child("a")?)?;
    assert_eq!(name, "a");
    assert_eq!(first.name, format!("a-{}", &parent.id.to_string()[..8]));
    // A retry returns the original child without counting it again.
    assert_eq!(
        store
            .spawn_child(&parent, request, child("a")?)?
            .workload
            .id,
        first.id
    );
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), child("a")?),
        Err(StoreError::Conflict(_))
    ));

    let mut large = child("large")?;
    large.template.launch.resources.vcpus = 2;
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), large),
        Err(StoreError::QuotaExceeded(_))
    ));
    let mut image = child("image")?;
    image.template.launch.source = Source::Image("other:1".into());
    assert!(denied(store.spawn_child(&parent, RequestId::new(), image)));
    let mut wider = child("wider")?;
    wider.template.launch.egress = cell_model::EgressPolicy::Public;
    assert!(denied(store.spawn_child(&parent, RequestId::new(), wider)));
    let mut writer = child("writer")?;
    writer.template.launch.ledgers = vec![Binding {
        name: valid_name("results"),
        access: Access::Append,
        ledger: None,
    }];
    assert!(denied(store.spawn_child(&parent, RequestId::new(), writer)));
    let mut published = child("published")?;
    published.template.placement = Placement::Cluster {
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
        .list_children(parent.id)?
        .into_iter()
        .map(|child| child.name)
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(
        store.find_child(parent.id, "b")?.name,
        format!("b-{}", &parent.id.to_string()[..8])
    );
    Ok(())
}

#[test]
fn test_children_run_on_their_parents_runtime_and_isolation() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent_on(
        &mut store,
        Some(budget()),
        Runtime::Docker,
        Isolation::Gvisor,
    )?;
    let Child {
        workload: child, ..
    } = store.spawn_child(&parent, RequestId::new(), child("a")?)?;
    let revision = store.find_workload_revision(child.revision)?;
    assert_eq!(revision.spec.launch.runtime, Runtime::Docker);
    assert_eq!(revision.spec.launch.isolation, Isolation::Gvisor);
    Ok(())
}

#[test]
fn test_a_sandbox_without_a_budget_cannot_start_children() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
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
fn test_children_outlive_a_running_parent_but_not_a_stopped_one() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let Child {
        workload: child, ..
    } = store.spawn_child(&parent, RequestId::new(), child("a")?)?;
    assert!(store.list_orphaned_children()?.is_empty());
    store.request_operation(parent.id, RequestId::new(), OperationKind::Stop)?;
    assert_eq!(store.list_orphaned_children()?, [child.id]);
    store.remove_workload(&child.id.to_string(), RequestId::new())?;
    assert!(store.list_orphaned_children()?.is_empty());
    Ok(())
}

fn budget_of(vcpus: u16, memory_mib: u32) -> ChildBudget {
    ChildBudget {
        max: 4,
        vcpus,
        memory_mib,
        images: vec!["crawler:1".into()],
    }
}

fn bind(
    store: &mut ControllerStore,
    child: &Workload,
    children: Option<ChildBudget>,
) -> Result<Instance> {
    let revision = store.find_workload_revision(child.revision)?;
    let request = child.replicas[0].run_request;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let mut resolved: InstanceSpec = serde_json::from_value(json!({
        "name": run.name, "image": format!("sha256:{}", "a".repeat(64)), "argv": ["/bin/true"], "environment": {},
        "resources": {"vcpus": 1, "memory_mib": 128, "writable_mib": 32},
    }))?;
    resolved.children = children;
    let manifest = cell_protocol::ContentDigest::read(b"fixed manifest".as_slice())?;
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            template: None,
            manifest: manifest.clone(),
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_instance(NewInstance::new(request, resolved).run(NamedCreation { run, manifest }))?
        .instance;
    Ok(store.find_instance(created.id)?)
}

fn lead(name: &str, children: ChildBudget) -> std::result::Result<Spec, serde_json::Error> {
    let mut spec = child(name)?;
    spec.template.launch.children = Some(children);
    Ok(spec)
}

#[test]
fn test_nested_budgets_are_carved_from_the_parents_and_narrow_down_the_tree() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget_of(4, 4096)))?;
    let mut wider = lead("wider", budget_of(1, 256))?;
    if let Some(own) = &mut wider.template.launch.children {
        own.images.push("other:1".into());
    }
    assert!(denied(store.spawn_child(&parent, RequestId::new(), wider)));
    // A lead takes its own CPU plus what it may give its children.
    assert!(matches!(
        store.spawn_child(
            &parent,
            RequestId::new(),
            lead("greedy", budget_of(4, 256))?
        ),
        Err(StoreError::QuotaExceeded(_))
    ));
    let Child {
        workload: first, ..
    } = store.spawn_child(&parent, RequestId::new(), lead("a", budget_of(1, 256))?)?;
    store.spawn_child(&parent, RequestId::new(), lead("b", budget_of(1, 256))?)?;
    assert!(matches!(
        store.spawn_child(&parent, RequestId::new(), child("c")?),
        Err(StoreError::QuotaExceeded(_))
    ));

    // The lead spends only its own budget, and its children end with it.
    let lead = bind(&mut store, &first, Some(budget_of(1, 256)))?;
    let Child {
        workload: worker, ..
    } = store.spawn_child(&lead, RequestId::new(), child("w")?)?;
    assert!(matches!(
        store.spawn_child(&lead, RequestId::new(), child("x")?),
        Err(StoreError::QuotaExceeded(_))
    ));
    store.remove_workload(&first.id.to_string(), RequestId::new())?;
    assert!(store.list_orphaned_children()?.contains(&worker.id));
    Ok(())
}

#[test]
fn test_trees_stop_four_levels_below_the_operators_sandbox() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let mut current = parent(&mut store, Some(budget_of(100, 100 * 1024)))?;
    for (level, cpu) in [50, 20, 10, 5].into_iter().enumerate() {
        let budget = budget_of(cpu, cpu as u32 * 1024);
        let Child { workload: next, .. } = store.spawn_child(
            &current,
            RequestId::new(),
            lead(&format!("l{level}"), budget.clone())?,
        )?;
        current = bind(&mut store, &next, Some(budget))?;
    }
    assert!(denied(store.spawn_child(
        &current,
        RequestId::new(),
        child("too-deep")?
    )));
    Ok(())
}

#[test]
fn test_children_never_reach_policies_or_brokers_their_parent_lacks() {
    use cell_model::{EgressPolicy, PolicyReference};
    let reference = |id| PolicyReference {
        id: uuid::Uuid::from_u128(id),
        revision: NonZeroU64::MIN,
    };
    let (none, public) = (EgressPolicy::None, EgressPolicy::Public);
    let (restricted, brokered) = (
        EgressPolicy::Restricted(reference(1)),
        EgressPolicy::Brokered(reference(1)),
    );
    let other = EgressPolicy::Brokered(reference(2));
    for parent in [none, public, restricted, brokered] {
        assert!(parent.permits_child(&none));
    }
    assert!(public.permits_child(&public));
    assert!(brokered.permits_child(&public));
    assert!(!restricted.permits_child(&public));
    assert!(!public.permits_child(&restricted));
    assert!(!public.permits_child(&brokered));
    assert!(restricted.permits_child(&restricted));
    assert!(brokered.permits_child(&restricted));
    assert!(brokered.permits_child(&brokered));
    assert!(!restricted.permits_child(&brokered));
    assert!(!brokered.permits_child(&other));
}

#[test]
fn test_commands_reach_only_a_parents_own_running_children_in_their_current_attempt() -> Result {
    use cell_model::Category;

    use crate::guest::{ChildOperation, GuestCall, GuestOperation, execute};

    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let Child {
        workload: worker, ..
    } = store.spawn_child(&parent, RequestId::new(), child("worker")?)?;
    let instance = bind(&mut store, &worker, None)?;
    let command = |name: &str, attempt| GuestCall {
        instance: parent.id,
        attempt: parent.attempt,
        operation: GuestOperation::Child(ChildOperation::Exec {
            name: name.into(),
            replica: 0,
            attempt,
            request: RequestId::new(),
            argv: Some(vec!["/bin/true".into()]),
        }),
    };
    let refusal = |store: &mut ControllerStore, call: &GuestCall| match execute(
        root.path(),
        store,
        None,
        call,
        UnixMillis::from_ms(1000),
    ) {
        Err(error) if error.category() == Category::Conflict => "conflict",
        Err(error) if error.category() == Category::NotFound => "not_found",
        Err(_) => "other error",
        Ok(_) => "accepted",
    };
    // Another sandbox's workload is not a child of this parent.
    assert_eq!(
        refusal(&mut store, &command("coordinator", None)),
        "not_found"
    );
    // A replica that has not booted has no VM to run a command in.
    assert_eq!(refusal(&mut store, &command("worker", None)), "conflict");
    // A command pinned to an earlier attempt is refused, never rerun.
    let stale = AttemptId::new();
    assert_ne!(stale, instance.attempt);
    assert_eq!(
        refusal(&mut store, &command("worker", Some(stale))),
        "conflict"
    );
    Ok(())
}
