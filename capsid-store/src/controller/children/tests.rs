use std::num::NonZeroU64;

use capsid_model::{
    ChildBudget, Isolation, OperationKind, Runtime, Source, ledger::Binding, time::UnixMillis,
};

use crate::{
    controller::children::*,
    testing::{
        self, Result,
        children::{bind, budget, child, parent, parent_on},
        valid_name,
    },
};

fn spawn(
    store: &mut ControllerStore,
    parent: &Instance,
    request: RequestId,
    spec: Spec,
) -> capsid_database::Result<Child> {
    let child = ChildDefinition::create(parent, spec)?;
    store.spawn_child(parent, request, child, None, UnixMillis::now())
}

fn denied(result: capsid_database::Result<Child>) -> bool {
    matches!(result, Err(StoreError::Denied(_)))
}

#[test]
fn test_children_stay_within_their_parents_budget_and_replay_by_request() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let request = RequestId::new();
    let Child {
        name,
        workload: first,
    } = spawn(&mut store, &parent, request, child("a")?)?;
    assert_eq!(name, "a");
    assert_eq!(first.name, format!("a-{}", &parent.id.to_string()[..8]));
    // A retry returns the original child without counting it again.
    assert_eq!(
        spawn(&mut store, &parent, request, child("a")?)?
            .workload
            .id,
        first.id
    );
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), child("a")?),
        Err(StoreError::Conflict(_))
    ));

    let mut large = child("large")?;
    large.template.launch.resources.vcpus = 2;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), large),
        Err(StoreError::QuotaExceeded(_))
    ));
    let mut image = child("image")?;
    image.template.launch.source = Source::Image("other:1".into());
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), image)));
    let mut wider = child("wider")?;
    wider.template.launch.egress = capsid_model::EgressPolicy::Public;
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), wider)));
    let mut writer = child("writer")?;
    writer.template.launch.ledgers = vec![Binding {
        name: valid_name("results"),
        access: Access::Append,
        ledger: None,
    }];
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), writer)));
    // The parent mounts no bundles, so its children cannot mount one.
    let mut mounted = child("mounted")?;
    mounted.template.launch.bundles = vec![capsid_model::bundle::Mount {
        bundle: capsid_protocol::ContentDigest::of(b"code"),
        target: "/srv/capsid".into(),
    }];
    assert!(denied(spawn(
        &mut store,
        &parent,
        RequestId::new(),
        mounted
    )));
    let mut published = child("published")?;
    published.template.placement = Placement::Cluster {
        labels: Default::default(),
    };
    assert!(denied(spawn(
        &mut store,
        &parent,
        RequestId::new(),
        published
    )));

    spawn(&mut store, &parent, RequestId::new(), child("b")?)?;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), child("c")?),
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
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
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
    } = spawn(&mut store, &parent, RequestId::new(), child("a")?)?;
    let revision = store.find_workload_revision(child.revision)?;
    assert_eq!(revision.spec.launch.runtime, Runtime::Docker);
    assert_eq!(revision.spec.launch.isolation, Isolation::Gvisor);
    Ok(())
}

#[test]
fn test_a_sandbox_without_a_budget_cannot_start_children() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, None)?;
    assert!(denied(spawn(
        &mut store,
        &parent,
        RequestId::new(),
        child("a")?
    )));
    Ok(())
}

#[test]
fn test_children_outlive_a_running_parent_but_not_a_stopped_one() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let Child {
        workload: child, ..
    } = spawn(&mut store, &parent, RequestId::new(), child("a")?)?;
    assert!(store.list_orphaned_children()?.is_empty());
    store.request_operation(parent.id, RequestId::new(), OperationKind::Stop)?;
    assert_eq!(store.list_orphaned_children()?, [child.id]);
    store.remove_workload(
        child.id.to_string(),
        RequestId::new(),
        UnixMillis::now(),
        &testing::boot(),
    )?;
    assert!(store.list_orphaned_children()?.is_empty());
    Ok(())
}

fn budget_of(vcpus: u16, memory_mib: u32) -> ChildBudget {
    ChildBudget {
        max: 4,
        vcpus,
        memory_mib,
        images: vec!["crawler:1".into()],
        templates: Vec::new(),
    }
}

fn lead(name: &str, children: ChildBudget) -> std::result::Result<Spec, serde_json::Error> {
    let mut spec = child(name)?;
    spec.template.launch.children = Some(children);
    Ok(spec)
}

#[test]
fn test_nested_budgets_are_carved_from_the_parents_and_narrow_down_the_tree() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget_of(4, 4096)))?;
    let mut wider = lead("wider", budget_of(1, 256))?;
    if let Some(own) = &mut wider.template.launch.children {
        own.images.push("other:1".into());
    }
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), wider)));
    // A lead takes its own CPU plus what it may give its children.
    assert!(matches!(
        spawn(
            &mut store,
            &parent,
            RequestId::new(),
            lead("greedy", budget_of(4, 256))?
        ),
        Err(StoreError::QuotaExceeded(_))
    ));
    let Child {
        workload: first, ..
    } = spawn(
        &mut store,
        &parent,
        RequestId::new(),
        lead("a", budget_of(1, 256))?,
    )?;
    spawn(
        &mut store,
        &parent,
        RequestId::new(),
        lead("b", budget_of(1, 256))?,
    )?;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), child("c")?),
        Err(StoreError::QuotaExceeded(_))
    ));

    // The lead spends only its own budget, and its children end with it.
    let lead = bind(&mut store, &first, Some(budget_of(1, 256)))?;
    let Child {
        workload: worker, ..
    } = spawn(&mut store, &lead, RequestId::new(), child("w")?)?;
    assert!(matches!(
        spawn(&mut store, &lead, RequestId::new(), child("x")?),
        Err(StoreError::QuotaExceeded(_))
    ));
    store.remove_workload(
        first.id.to_string(),
        RequestId::new(),
        UnixMillis::now(),
        &testing::boot(),
    )?;
    assert!(store.list_orphaned_children()?.contains(&worker.id));
    Ok(())
}

#[test]
fn test_trees_stop_four_levels_below_the_operators_sandbox() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let mut current = parent(&mut store, Some(budget_of(100, 100 * 1024)))?;
    for (level, cpu) in [50, 20, 10, 5].into_iter().enumerate() {
        let budget = budget_of(cpu, cpu as u32 * 1024);
        let Child { workload: next, .. } = spawn(
            &mut store,
            &current,
            RequestId::new(),
            lead(&format!("l{level}"), budget.clone())?,
        )?;
        current = bind(&mut store, &next, Some(budget))?;
    }
    assert!(denied(spawn(
        &mut store,
        &current,
        RequestId::new(),
        child("too-deep")?
    )));
    Ok(())
}

#[test]
fn test_children_never_reach_policies_or_brokers_their_parent_lacks() {
    use capsid_model::{EgressPolicy, PolicyReference};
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
fn test_a_child_starts_only_from_a_template_its_parents_budget_names() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(
        &mut store,
        Some(ChildBudget {
            templates: vec!["py-packages".into()],
            ..budget()
        }),
    )?;
    let mut other = child("other")?;
    other.template.launch.source = Source::Template("py-other".into());
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), other)));
    let mut packaged = child("packaged")?;
    packaged.template.launch.source = Source::Template("py-packages".into());
    assert!(!denied(spawn(
        &mut store,
        &parent,
        RequestId::new(),
        packaged
    )));
    Ok(())
}

#[test]
fn test_children_draw_on_their_parents_budget_not_the_project_quota() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(
        &capsid_model::project::CreateRequest {
            request_id: RequestId::new(),
            name: "team-a".into(),
            quota: capsid_model::project::Quota {
                instances: Some(1),
                ..Default::default()
            },
            policy: None,
            labels: Default::default(),
        },
        capsid_model::time::UnixMillis::from_ms(1),
    )?;
    store.set_scope(Some(team.id));
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let Child { workload, .. } = spawn(&mut store, &parent, RequestId::new(), child("a")?)?;
    let bound = bind(&mut store, &workload, None)?;
    assert_eq!(bound.project, team.id);
    let usage = store.project_usage(team.id)?;
    assert_eq!(usage.instances, 1);
    assert_eq!(usage.vcpus, u64::from(parent.spec.resources.vcpus) + 2);
    Ok(())
}

#[test]
fn test_a_child_cannot_widen_its_projects_policy() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(
        &capsid_model::project::CreateRequest {
            request_id: RequestId::new(),
            name: "team-a".into(),
            quota: Default::default(),
            policy: None,
            labels: Default::default(),
        },
        capsid_model::time::UnixMillis::from_ms(1),
    )?;
    store.set_scope(Some(team.id));
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let mut gpu = child("gpu")?;
    gpu.template.launch.resources.gpus = 1;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), gpu),
        Err(StoreError::Denied(_))
    ));
    Ok(())
}
