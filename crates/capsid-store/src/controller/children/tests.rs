use std::num::NonZeroU64;

use capsid_core::{Category, testing::Result};
use capsid_model::{
    bundle,
    ledger::{self, Binding},
    project, script,
    time::UnixMillis,
    workload::State,
};

use crate::{
    controller::children::*,
    scope::Scope,
    testing::{
        self,
        children::{bind, budget, child, parent},
        valid_name,
    },
};

fn spawn(
    store: &mut ControllerStore,
    parent: &Instance,
    request: RequestId,
    spec: Spec,
) -> capsid_database::Result<Child> {
    let child = ChildDefinition::create(store, Parent::Instance(parent), spec)?;
    store.spawn_child(Parent::Instance(parent), request, child, UnixMillis::now())
}

fn denied(result: capsid_database::Result<Child>) -> bool {
    matches!(result, Err(ref error) if error.category() == Category::PermissionDenied)
}

#[test]
fn test_children_stay_within_their_parents_budget_and_replay_by_request() -> Result {
    let mut store = testing::store()?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: valid_name("results"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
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
        Err(ref error) if error.category() == Category::Conflict
    ));

    let mut large = child("large")?;
    large.template.launch.resources.vcpus = 2;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), large),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    let mut image = child("image")?;
    image.template.launch.image = "other:1".into();
    assert!(denied(spawn(&mut store, &parent, RequestId::new(), image)));
    let mut wider = child("wider")?;
    wider.template.launch.egress = Egress::Public;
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
    mounted.template.launch.bundles = vec![bundle::Mount {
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
    published.template.launch.placement = Rules::on(capsid_model::NodeId::new());
    assert!(denied(spawn(
        &mut store,
        &parent,
        RequestId::new(),
        published
    )));

    spawn(&mut store, &parent, RequestId::new(), child("b")?)?;
    assert!(matches!(
        spawn(&mut store, &parent, RequestId::new(), child("c")?),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    let names: Vec<_> = store
        .list_children(Parent::Instance(&parent))?
        .into_iter()
        .map(|child| child.name)
        .collect();
    assert_eq!(names, ["a", "b"]);
    let b = store.find_child(Parent::Instance(&parent), "b")?;
    assert_eq!(b.name, format!("b-{}", &parent.id.to_string()[..8]));

    // A removed child is gone by its name, though its record stays a while.
    let removing = store.remove_workload(b.id, RequestId::new(), false, UnixMillis::now())?;
    for replica in &removing.replicas {
        store.observe_replica(
            b.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.finish_workload_removal(b.id, UnixMillis::now())?;
    let gone = store.find_child(Parent::Instance(&parent), "b").err();
    assert_eq!(gone.map(|error| error.category()), Some(Category::NotFound));
    Ok(())
}

#[test]
fn test_children_never_reach_policies_or_brokers_their_parent_lacks() {
    use capsid_model::{EgressId, EgressPolicy, PolicyReference};
    let reference = |id| PolicyReference {
        id: EgressId::from_uuid(uuid::Uuid::from_u128(id)),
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
fn test_children_draw_on_their_parents_budget_not_the_project_quota() -> Result {
    let mut store = testing::store()?;
    let team = testing::limited_project(
        &mut store,
        "team-a",
        vec![(project::Limit::Instances, Some(1))],
    )?;
    store.set_scope(Scope::Project(team.id));
    store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: valid_name("results"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let Child { workload, .. } = spawn(&mut store, &parent, RequestId::new(), child("a")?)?;
    let bound = bind(&mut store, &workload, None)?;
    assert_eq!(bound.project, team.id);
    let usage = store.project_usage(team.id)?;
    assert_eq!(usage.get(project::Limit::Instances), 1);
    assert_eq!(
        usage.get(project::Limit::Vcpus),
        u64::from(parent.spec.resources.vcpus) + 2
    );
    Ok(())
}

#[test]
fn test_a_scripts_sandboxes_belong_to_the_script_on_every_host_until_it_is_removed() -> Result {
    let mut store = testing::store()?;
    let spec: script::Spec = serde_json::from_value(serde_json::json!({
        "name": "agent",
        "main": "index.js",
        "sandboxes": {"max": 1, "vcpus": 2, "memory_mib": 1024, "images": ["crawler:1"]},
    }))?;
    let module = script::Module {
        name: "index.js".to_owned(),
        kind: script::ModuleKind::Esm,
        source: "export default {}".to_owned(),
    };
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(spec.clone())?,
        vec![module],
        UnixMillis::now(),
    )?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: valid_name("results"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    // Two replicas of the script host act for the same script.
    let first = parent(&mut store, None)?;
    let mut second = first.clone();
    second.id = InstanceId::new();
    let on = |host| Parent::Script {
        host,
        script: version.script,
        spec: &spec,
    };

    let definition = ChildDefinition::create(&store, on(&first), child("a")?)?;
    let made = store.spawn_child(on(&first), RequestId::new(), definition, UnixMillis::now())?;
    assert_eq!(
        made.workload.name,
        format!("a-{}", &version.script.to_string()[..8])
    );
    assert_eq!(store.list_children(on(&second))?.len(), 1);
    assert_eq!(store.find_child(on(&second), "a")?.id, made.workload.id);
    assert_eq!(store.list_children(Parent::Instance(&first))?.len(), 0);

    let definition = ChildDefinition::create(&store, on(&second), child("b")?)?;
    assert!(matches!(
        store.spawn_child(on(&second), RequestId::new(), definition, UnixMillis::now()),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    let mut writer = child("writer")?;
    writer.template.launch.buckets = vec!["files".parse()?];
    assert!(matches!(
        ChildDefinition::create(&store, on(&first), writer),
        Err(ref error) if error.category() == Category::PermissionDenied
    ));
    let mut caller = child("caller")?;
    caller.template.launch.functions = [valid_name("embed")].into();
    assert!(ChildDefinition::create(&store, on(&first), caller).is_err());

    // The hosts stopping leaves the script's sandboxes; removing the script
    // ends them.
    assert_eq!(store.list_orphaned_children()?, []);
    store.remove_script("agent")?;
    assert_eq!(store.list_orphaned_children()?, [made.workload.id]);
    Ok(())
}
