use capsid_core::{Category, testing::Result};
use capsid_model::{
    DesiredState, InstanceSpec, ObservedState, OperationKind, ProjectId, RequestId, Valid,
    VolumeMount, checkpoint,
    kms::{KeySpec, KeyType, KmsKey},
    ledger, pool, private_network,
    profile::{LimitsUpdate, ProfileUpdate},
    project::{CreateRequest, Limit, Project},
    time::UnixMillis,
    volume, workload,
};

use crate::{
    ControllerStore,
    scope::Scope,
    testing,
    testing::{new_instance, node},
};

fn request(name: &str) -> CreateRequest {
    CreateRequest {
        request_id: RequestId::new(),
        path: name.into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    }
}

#[test]
fn test_names_are_unique_per_project_and_lookups_stay_in_scope() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: testing::valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let default = store.create_volume(
        RequestId::new(),
        Valid::create(spec.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    store.set_scope(Scope::Project(team.id));
    let owned = store.create_volume(
        RequestId::new(),
        Valid::create(spec.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    assert!(matches!(
        store.create_volume(RequestId::new(), Valid::create(spec)?, node(), UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.find_volume("data")?.id, owned.id);
    assert!(store.find_volume(default.id).is_err());
    assert_eq!(store.list_volumes()?.len(), 1);
    assert!(store.remove_project("team-a").is_err());
    store.set_scope(Scope::All);
    assert!(matches!(
        store.find_volume("data"),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.find_volume(default.id)?.project, ProjectId::DEFAULT);
    assert_eq!(store.list_volumes()?.len(), 2);
    Ok(())
}

#[test]
fn test_a_request_id_replayed_from_another_project_conflicts_without_detail() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: testing::valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let reused = RequestId::new();
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let created = store.create_volume(
        reused,
        Valid::create(spec.clone())?,
        node(),
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .create_volume(
                reused,
                Valid::create(spec.clone())?,
                node(),
                UnixMillis::now()
            )?
            .id,
        created.id
    );
    let mut other = spec.clone();
    other.name = testing::valid_name("other");
    let Err(different) =
        store.create_volume(reused, Valid::create(other)?, node(), UnixMillis::now())
    else {
        return Err("a different request under a used ID was accepted".into());
    };
    assert_eq!(different.category(), Category::Conflict);
    let different = different.to_string();

    store.set_scope(Scope::Project(team.id));
    let Err(foreign) = store.create_volume(reused, Valid::create(spec)?, node(), UnixMillis::now())
    else {
        return Err("another project's request ID was replayed".into());
    };
    assert_eq!(foreign.category(), Category::Conflict);
    let foreign = foreign.to_string();
    assert_eq!(foreign, different);
    assert_eq!(store.list_volumes()?, []);
    Ok(())
}

#[test]
fn test_a_spec_cannot_reference_another_projects_volume_or_network_by_id() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: testing::valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node(),
        UnixMillis::now(),
    )?;
    let network = store.create_private_network(
        RequestId::new(),
        Valid::create(private_network::NetworkSpec {
            name: "app".parse()?,
            services: vec!["db:5432".parse()?],
            ordinals: Default::default(),
            holders: Default::default(),
            addresses: Default::default(),
            imports: Default::default(),
        })?,
        UnixMillis::now(),
    )?;

    store.set_scope(Scope::Project(team.id));
    let mounted = InstanceSpec {
        mounts: vec![VolumeMount {
            volume: volume.id,
            target: "/data".into(),
            read_only: false,
        }],
        ..testing::spec("mounted")
    };
    let attached = InstanceSpec {
        private_network: Some(private_network::Attachment {
            network: network.id,
            provide: Vec::new(),
            allow: vec!["db:5432".parse()?],
            callers: Vec::new(),
            http: Vec::new(),
        }),
        ..testing::spec("attached")
    };
    for spec in [mounted, attached] {
        assert!(matches!(
            store.create_instance(new_instance(RequestId::new(), spec)),
            Err(ref error) if error.is_not_found()
        ));
    }
    assert_eq!(store.list_instances()?, []);
    Ok(())
}

fn limited(
    store: &mut ControllerStore,
    name: &str,
    limits: Vec<(Limit, Option<u64>)>,
) -> Result<Project> {
    testing::limited_project(store, name, limits)
}

// Sets limits on the profile named for the project, which `limited` gives it.
fn set_limits(
    store: &mut ControllerStore,
    name: &str,
    limits: Vec<(Limit, Option<u64>)>,
) -> Result {
    let update = ProfileUpdate {
        limits: LimitsUpdate {
            limits,
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name(name), &update)?;
    Ok(())
}

fn refused<T>(result: capsid_database::Result<T>) -> Result<String> {
    match result {
        Err(error) if error.category() == Category::QuotaExceeded => Ok(error.to_string()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("the quota admitted a change past its limit".into()),
    }
}

#[test]
fn test_instances_stop_at_the_quota_and_a_lowered_quota_stops_nothing() -> Result {
    let mut store = testing::store()?;
    let team = limited(
        &mut store,
        "team-a",
        vec![(Limit::Instances, Some(2)), (Limit::Vcpus, Some(2))],
    )?;
    store.set_scope(Scope::Project(team.id));
    for name in ["a", "b"] {
        store.create_instance(new_instance(RequestId::new(), testing::small_spec(name)))?;
    }
    let message =
        refused(store.create_instance(new_instance(RequestId::new(), testing::small_spec("c"))))?;
    assert_eq!(
        message,
        "project team-a uses 2 of 2 vCPUs; this needs 1; the provider can raise it with `capsid profile put team-a --vcpus` or give the project another profile"
    );
    assert_eq!(store.project_usage(team.id)?.get(Limit::Vcpus), 2);

    // Another project's instances do not count.
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    store.create_instance(new_instance(RequestId::new(), testing::small_spec("c")))?;

    set_limits(&mut store, "team-a", vec![(Limit::Vcpus, Some(1))])?;
    store.set_scope(Scope::Project(team.id));
    let a = store.find_instance("a")?;
    assert_eq!(a.desired, DesiredState::Running);
    store.observe_instance(
        a.id,
        a.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    // The instance still holds its slot and disk, but no compute while stopped.
    assert_eq!(store.project_usage(team.id)?.get(Limit::Vcpus), 1);
    refused(store.request_operation(
        a.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    ))?;
    store.request_operation(
        a.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_deploys_and_scales_count_their_added_replicas() -> Result {
    let mut store = testing::store()?;
    let team = limited(&mut store, "team-a", vec![(Limit::Instances, Some(2))])?;
    store.set_scope(Scope::Project(team.id));
    let mut spec = testing::children::child("crawl")?;
    spec.template.kind = workload::Kind::Service;
    spec.replicas = 3;
    refused(store.deploy_workload(
        RequestId::new(),
        Valid::create(spec.clone())?,
        UnixMillis::now(),
    ))?;
    spec.replicas = 2;
    store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    refused(store.scale_workload("crawl", RequestId::new(), 3, UnixMillis::now()))?;
    store.scale_workload("crawl", RequestId::new(), 1, UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_an_instance_creation_is_not_replayed_for_another_project() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let reused = RequestId::new();
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    let created = store.create_instance(new_instance(reused, testing::spec("app")))?;
    assert_eq!(
        store
            .create_instance(new_instance(reused, testing::spec("app")))?
            .instance
            .id,
        created.instance.id
    );

    store.set_scope(Scope::Project(team.id));
    let Err(message) = store.create_instance(new_instance(reused, testing::spec("app"))) else {
        return Err("another project's creation was replayed".into());
    };
    assert_eq!(message.category(), Category::Conflict);
    let message = message.to_string();
    assert!(!message.contains(&created.instance.id.to_string()));
    assert!(
        store
            .replay_create_instance(reused, &testing::spec("app"))
            .is_err()
    );
    assert!(store.get_creation(reused)?.is_none());
    assert_eq!(store.list_instances()?, []);
    Ok(())
}

#[test]
fn test_a_pool_member_runs_in_its_pools_project() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(team.id));
    let spec: pool::Spec = serde_json::from_value(serde_json::json!({
        "name":"agents","image":"python","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let sandbox = testing::spec("agents");
    let pool = store.deploy_pool(
        Valid::create(pool::DeployRequest {
            request_id: RequestId::new(),
            spec,
            recreate: false,
        })?,
        format!("sha256:{}", "c".repeat(64)).parse()?,
        sandbox,
        UnixMillis::from_ms(1),
    )?;

    // The controller loop that fills the pool has no project of its own.
    store.set_scope(Scope::All);
    let member = store
        .allocate_pool_member(pool.id, UnixMillis::now())?
        .ok_or("member allocation refused")?;
    store.begin_pool_member(&member, UnixMillis::now())?;
    let intent = store
        .get_run_intent(member.run_request)?
        .ok_or("missing member intent")?;
    assert_eq!(intent.project, team.id);
    Ok(())
}

#[test]
fn test_an_unnamed_record_keeps_its_project_from_removal() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(team.id));
    let instance = store
        .create_instance(new_instance(RequestId::new(), testing::spec("app")))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    let checkpoint = store.create_checkpoint(
        &checkpoint::CreateRequest {
            request_id: RequestId::new(),
            instance: "app".into(),
            name: None,
            keep_running: false,
            page_cache: None,
        },
        UnixMillis::from_ms(1),
    )?;
    // The unnamed checkpoint is listed by its ID.
    let refused = store.remove_project(team.id);
    assert!(
        matches!(&refused, Err(error) if error.category() == Category::Conflict && error.to_string().contains(&checkpoint.id.to_string())),
        "{refused:?}"
    );
    Ok(())
}

fn purge_pass(store: &mut ControllerStore, at: u64) -> Result<Vec<Project>> {
    Ok(store.advance_project_removals(UnixMillis::from_ms(at))?)
}

#[test]
fn test_a_purge_stops_and_removes_everything_then_the_project() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(team.id));
    let app = store
        .create_instance(new_instance(RequestId::new(), testing::spec("app")))?
        .instance;
    store.observe_instance(
        app.id,
        app.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    let ledger = store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: testing::valid_name("tasks"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    store.create_private_network(
        RequestId::new(),
        Valid::create(private_network::NetworkSpec {
            name: "app".parse()?,
            services: vec!["db:5432".parse()?],
            ordinals: Default::default(),
            holders: Default::default(),
            addresses: Default::default(),
            imports: Default::default(),
        })?,
        UnixMillis::now(),
    )?;
    store.set_scope(Scope::All);

    let purge = RequestId::new();
    let removing = store.begin_project_removal(team.id, purge, UnixMillis::from_ms(2))?;
    assert_eq!(
        removing.removal.as_ref().map(|removal| removal.request_id),
        Some(purge)
    );
    assert_eq!(
        store.begin_project_removal("team", RequestId::new(), UnixMillis::from_ms(3))?,
        removing
    );
    assert!(store.remove_project(team.id).is_err());
    store.set_scope(Scope::Project(team.id));
    let refused = store.create_instance(new_instance(RequestId::new(), testing::spec("new")));
    assert!(
        matches!(&refused, Err(error) if error.category() == Category::Conflict && error.to_string().contains("purged")),
        "{refused:?}"
    );
    store.set_scope(Scope::All);

    // The first pass asks the running instance to stop; the ledger and the
    // network go at once.
    assert_eq!(purge_pass(&mut store, 10)?, []);
    let stopping = store.find_instance(app.id)?;
    assert_eq!(stopping.desired, DesiredState::Stopped);
    assert!(store.find_ledger(ledger.id).is_err());
    store.observe_instance(
        app.id,
        app.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    // A second pass by a new leader repeats the same requests.
    assert_eq!(purge_pass(&mut store, 20)?, []);
    assert_eq!(purge_pass(&mut store, 21)?, []);
    assert_eq!(store.find_instance(app.id)?.desired, DesiredState::Absent);
    store.observe_instance(
        app.id,
        app.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    let removed = purge_pass(&mut store, 30)?;
    assert_eq!(removed.len(), 1);
    assert_eq!(removed[0].id, team.id);
    assert!(store.find_project(team.id).is_err());
    assert_eq!(store.list_removing_projects()?, []);
    Ok(())
}

#[test]
fn test_a_purge_waits_until_what_holds_it_up_is_removed() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(team.id));
    let ledger = store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: testing::valid_name("tasks"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    let bound = InstanceSpec {
        ledgers: vec![ledger::Binding {
            name: testing::valid_name("tasks"),
            access: ledger::Access::Read,
            ledger: Some(ledger.id),
        }],
        ..testing::spec("reader")
    };
    let reader = store
        .create_instance(new_instance(RequestId::new(), bound))?
        .instance;
    store.set_scope(Scope::All);
    store.begin_project_removal(team.id, RequestId::new(), UnixMillis::from_ms(2))?;
    // The instance is still starting, so its ledger cannot go yet.
    purge_pass(&mut store, 10)?;
    store.observe_instance(
        reader.id,
        reader.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    purge_pass(&mut store, 20)?;
    store.observe_instance(
        reader.id,
        reader.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    // The ledger goes, and with it the last record, so the project goes too.
    assert_eq!(purge_pass(&mut store, 30)?.len(), 1);
    assert!(store.find_project(team.id).is_err());
    Ok(())
}

#[test]
fn test_a_project_with_only_keys_is_not_empty_and_a_purge_removes_them() -> Result {
    let (mut store, keyring, project) = testing::keyed_project()?;
    store.create_kms_key(
        &keyring,
        Valid::create(KeySpec {
            name: testing::valid_name("orders"),
            key_type: KeyType::Aes256Gcm,
            rotate_every_ms: None,
        })?,
        UnixMillis::from_ms(1),
    )?;
    assert!(store.remove_project(project).is_err());

    store.set_scope(Scope::All);
    store.begin_project_removal(project, RequestId::new(), UnixMillis::from_ms(2))?;
    assert_eq!(purge_pass(&mut store, 10)?.len(), 1);
    assert_eq!(store.list_kms_keys()?, [] as [KmsKey; 0]);
    Ok(())
}

fn child(store: &mut ControllerStore, path: &str, profile: Option<&str>) -> Result<Project> {
    let request = CreateRequest {
        profile: profile.map(testing::valid_name),
        ..request(path)
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(1))?)
}

#[test]
fn test_projects_nest_and_a_caller_sees_only_its_own_subtree() -> Result {
    let mut store = testing::store()?;
    let x = child(&mut store, "x", None)?;
    let acme = child(&mut store, "x/acme", None)?;
    let shop = child(&mut store, "x/acme/shop", None)?;
    child(&mut store, "y", None)?;
    assert_eq!(acme.parent, Some(x.id));
    child(&mut store, "x/acme/shop/a", None)?;
    child(&mut store, "x/acme/shop/a/b", None)?;

    // From `x/acme`, paths start at `acme`, and nothing above or beside it
    // can be named.
    store.set_home(Some(acme.id));
    assert_eq!(store.find_project("acme/shop")?.id, shop.id);
    let mine = store.find_project(acme.id)?;
    assert_eq!((mine.path.as_str(), mine.parent), ("acme", None));
    assert!(store.find_project("x").is_err());
    assert!(store.find_project(x.id).is_err());
    assert!(store.find_project("y").is_err());
    let paths: Vec<_> = store
        .list_projects()?
        .into_iter()
        .map(|project| project.path)
        .collect();
    assert_eq!(paths, ["acme", "acme/shop", "acme/shop/a", "acme/shop/a/b"]);
    child(&mut store, "acme/blog", None)?;
    store.set_home(None);

    // A project with children is not removed.
    assert!(store.remove_project(acme.id).is_err());
    Ok(())
}
