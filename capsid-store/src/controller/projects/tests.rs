use capsid_core::{Category, testing::Result};
use capsid_database::records;
use capsid_model::{
    DesiredState, InstanceSpec, ObservedState, OperationKind, ProjectId, RequestId, RevisionId,
    RunSpec, Valid, VolumeMount, checkpoint,
    kms::{KeySpec, KeyType, KmsKey},
    ledger, pool, private_network,
    profile::{Ceiling, LimitsUpdate, ProfileUpdate},
    project::{CreateRequest, Limit, Project, Suspension, UpdateRequest},
    registry::RegistryLogin,
    run::RunSource,
    time::UnixMillis,
    volume, workload,
};

use crate::{
    ControllerStore,
    controller::projects::quota,
    receipts::{self, RequestKind},
    scope::{Scope, in_scope},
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
fn test_projects_are_created_once_and_default_is_fixed() -> Result {
    let mut store = testing::store()?;
    let create = request("team-a");
    let project = store.create_project(&create, UnixMillis::from_ms(1))?;
    assert_eq!(
        store.create_project(&create, UnixMillis::from_ms(2))?,
        project
    );
    assert!(matches!(
        store.create_project(&request("team-a"), UnixMillis::from_ms(3)),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(
        store
            .create_project(&request("default"), UnixMillis::from_ms(3))
            .is_err()
    );
    assert!(
        store
            .create_project(&request("Team"), UnixMillis::from_ms(3))
            .is_err()
    );
    assert_eq!(store.find_project("default")?.id, ProjectId::DEFAULT);
    assert_eq!(store.find_project(project.id.to_string())?, project);
    let names: Vec<_> = store
        .list_projects()?
        .into_iter()
        .map(|project| project.name)
        .collect();
    assert_eq!(names, ["default", "team-a"]);
    assert!(
        store
            .update_project("default", &UpdateRequest::default(), UnixMillis::from_ms(1))
            .is_err()
    );
    assert!(store.remove_project("default").is_err());
    Ok(())
}

#[test]
fn test_a_project_takes_its_profile_and_a_used_profile_stays() -> Result {
    let mut store = testing::store()?;
    store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let terms = store.project_terms("team-a")?;
    assert_eq!(
        terms.levels[0]
            .profile
            .as_ref()
            .map(|profile| profile.name.as_str()),
        Some("default")
    );
    let missing = UpdateRequest {
        profile: Some(Some(testing::valid_name("pro"))),
        ..UpdateRequest::default()
    };
    assert!(
        store
            .update_project("team-a", &missing, UnixMillis::from_ms(1))
            .is_err()
    );

    let pro = ProfileUpdate {
        limits: LimitsUpdate {
            limits: vec![(Limit::Vcpus, Some(8))],
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name("pro"), &pro)?;
    store.update_project("team-a", &missing, UnixMillis::from_ms(1))?;
    let terms = store.project_terms("team-a")?;
    assert_eq!(terms.limit(Limit::Vcpus), Some(8));
    assert!(matches!(
        store.remove_profile(None, "pro"),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(store.remove_profile(None, "default").is_err());
    assert!(
        store
            .put_profile(None, &testing::valid_name("unrestricted"), &pro)
            .is_err()
    );

    store.remove_project("team-a")?;
    assert!(store.find_project("team-a").is_err());
    store.remove_profile(None, "pro")?;
    let names: Vec<_> = store
        .list_profiles(None)?
        .profiles
        .into_iter()
        .map(|profile| profile.name)
        .collect();
    assert_eq!(names, ["default", "unrestricted"]);
    Ok(())
}

#[test]
fn test_a_restriction_only_lowers_the_profile() -> Result {
    let mut store = testing::store()?;
    let team = limited(&mut store, "team-a", vec![(Limit::Vcpus, Some(8))])?;
    store.set_scope(Scope::Project(team.id));
    let restricted = store.restrict_project(&LimitsUpdate {
        limits: vec![(Limit::Vcpus, Some(2)), (Limit::Instances, Some(1))],
        ceilings: vec![(Ceiling::JobAttempts, Some(3))],
        ..LimitsUpdate::default()
    })?;
    assert_eq!(restricted.restriction.quota.get(Limit::Vcpus), Some(2));
    let terms = store.project_terms(team.id)?;
    assert_eq!(terms.limit(Limit::Vcpus), Some(2));
    assert_eq!(terms.ceiling(Ceiling::JobAttempts), 3);
    store.create_instance(new_instance(RequestId::new(), testing::small_spec("a")))?;
    let message =
        refused(store.create_instance(new_instance(RequestId::new(), testing::small_spec("b"))))?;
    assert!(
        message.contains(
            "a project admin can change it with `capsid --project team-a project restrict --instances`"
        ),
        "{message}"
    );

    // A restriction above the profile changes nothing.
    store.restrict_project(&LimitsUpdate {
        limits: vec![(Limit::Vcpus, Some(64))],
        ..LimitsUpdate::default()
    })?;
    assert_eq!(store.project_terms(team.id)?.limit(Limit::Vcpus), Some(8));
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    assert!(store.restrict_project(&LimitsUpdate::default()).is_err());
    Ok(())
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
fn test_volumes_and_backups_count_toward_disk_and_snapshots() -> Result {
    let mut store = testing::store()?;
    let team = limited(
        &mut store,
        "team-a",
        vec![(Limit::DiskMib, Some(100)), (Limit::SnapshotMib, Some(60))],
    )?;
    store.set_scope(Scope::Project(team.id));
    let spec = |name: &str, size_mib| volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: testing::valid_name(name),
        size_mib,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(spec("data", 64))?,
        node(),
        UnixMillis::now(),
    )?;
    refused(store.create_volume(
        RequestId::new(),
        Valid::create(spec("more", 64))?,
        node(),
        UnixMillis::now(),
    ))?;
    store.create_volume(
        RequestId::new(),
        Valid::create(spec("small", 36))?,
        node(),
        UnixMillis::now(),
    )?;
    assert_eq!(store.project_usage(team.id)?.get(Limit::DiskMib), 100);

    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let backup = volume::backup::CreateRequest {
        request_id: RequestId::new(),
        name: None,
    };
    refused(store.create_backup("data", &backup, UnixMillis::from_ms(2)))?;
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
fn test_pending_runs_hold_their_place_until_cancelled() -> Result {
    let mut store = testing::store()?;
    let team = limited(&mut store, "team-a", vec![(Limit::Instances, Some(1))])?;
    store.set_scope(Scope::Project(team.id));
    let run = |name: &str| -> Result<RunSpec> {
        let mut run = testing::children::child(name)?
            .template
            .run(RevisionId::new());
        run.name = testing::valid_name(name);
        Ok(run)
    };
    let source = |name: &str| -> Result<RunSource> {
        Ok(RunSource::Registry {
            reference: format!("{name}:1").parse()?,
            pull_request: RequestId::new(),
        })
    };
    let first = store.begin_run(RequestId::new(), run("a")?, source("a")?, UnixMillis::now())?;
    refused(store.begin_run(RequestId::new(), run("b")?, source("b")?, UnixMillis::now()))?;
    assert_eq!(store.project_usage(team.id)?.get(Limit::Instances), 1);
    store.cancel_run(first.request_id, UnixMillis::now())?;
    assert_eq!(store.project_usage(team.id)?.get(Limit::Instances), 0);
    store.begin_run(RequestId::new(), run("b")?, source("b")?, UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_a_receipt_written_without_a_scope_belongs_to_default() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let spec = || ledger::Spec {
        name: testing::valid_name("tasks"),
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    };
    let reused = RequestId::new();
    // A cluster admin who selected every project creates in `default`.
    store.set_scope(Scope::All);
    let created = store.create_ledger(reused, Valid::create(spec())?, UnixMillis::now())?;
    assert_eq!(created.project, ProjectId::DEFAULT);
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    assert_eq!(
        store.create_ledger(reused, Valid::create(spec())?, UnixMillis::now())?,
        created
    );
    store.set_scope(Scope::Project(team.id));
    assert!(matches!(
        store.create_ledger(reused, Valid::create(spec())?, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.list_ledgers()?, []);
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

fn ledger(name: &str) -> Result<Valid<ledger::Spec>> {
    Ok(Valid::create(ledger::Spec {
        name: testing::valid_name(name),
        max_mib: None,
        spread: None,
        keep_snapshots: None,
    })?)
}

#[test]
fn test_a_project_holds_its_default_share_of_a_cluster_limit() -> Result {
    let mut store = testing::store()?;
    let team = limited(&mut store, "team-a", Vec::new())?;
    let other = store.create_project(&request("team-b"), UnixMillis::from_ms(1))?;
    let share = Limit::Ledgers
        .default_share()
        .ok_or("ledgers have no share")?;
    store.set_scope(Scope::Project(team.id));
    for index in 0..share {
        store.create_ledger(
            RequestId::new(),
            ledger(&format!("ledger-{index}"))?,
            UnixMillis::now(),
        )?;
    }
    let Err(message) =
        store.create_ledger(RequestId::new(), ledger("one-more")?, UnixMillis::now())
    else {
        return Err("a ledger past the default share was created".into());
    };
    assert_eq!(message.category(), Category::QuotaExceeded);
    let message = message.to_string();
    assert!(message.contains("--ledgers"), "{message}");
    assert_eq!(store.project_usage(team.id)?.get(Limit::Ledgers), share);

    // Another project still has its own share, and a removed ledger frees a
    // place in its project.
    store.set_scope(Scope::Project(other.id));
    store.create_ledger(RequestId::new(), ledger("ledger-0")?, UnixMillis::now())?;
    store.set_scope(Scope::Project(team.id));
    store.remove_ledger("ledger-0", RequestId::new(), UnixMillis::now())?;
    store.create_ledger(RequestId::new(), ledger("replacement")?, UnixMillis::now())?;

    // The provider raises the limit up to the cluster's.
    set_limits(
        &mut store,
        "team-a",
        vec![(Limit::Ledgers, Some(share + 1))],
    )?;
    store.create_ledger(RequestId::new(), ledger("one-more")?, UnixMillis::now())?;
    Ok(())
}

#[test]
fn test_default_shares_only_the_cluster_limit() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let cap = Limit::Ledgers.cluster_cap().ok_or("ledgers have no cap")?;
    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    for index in 0..cap {
        store.create_ledger(
            RequestId::new(),
            ledger(&format!("ledger-{index}"))?,
            UnixMillis::now(),
        )?;
    }
    store.set_scope(Scope::Project(team.id));
    let Err(message) = store.create_ledger(RequestId::new(), ledger("first")?, UnixMillis::now())
    else {
        return Err("a ledger past the cluster cap was created".into());
    };
    assert_eq!(message.category(), Category::QuotaExceeded);
    let message = message.to_string();
    assert!(message.contains("the cluster holds"), "{message}");
    Ok(())
}

#[test]
fn test_a_shared_queue_keeps_room_for_other_projects() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    let other = store.create_project(&request("team-b"), UnixMillis::from_ms(1))?;
    // A queue of four ledgers, so each project other than `default` holds one.
    let queued = concat!(
        "
        SELECT COUNT(*) FROM ledgers
        WHERE name IS NOT NULL
            AND (",
        in_scope!("?1"),
        ")"
    );
    let admit = |store: &ControllerStore, project| {
        quota::admit_queued(&store.connection, project, queued, 4, "test queue")
    };
    store.set_scope(Scope::Project(team.id));
    admit(&store, team.id)?;
    store.create_ledger(RequestId::new(), ledger("queued")?, UnixMillis::now())?;
    assert!(matches!(admit(&store, team.id), Err(ref error) if error.is_busy()));
    admit(&store, other.id)?;

    store.set_scope(Scope::Project(ProjectId::DEFAULT));
    for name in ["first", "second", "third"] {
        admit(&store, ProjectId::DEFAULT)?;
        store.create_ledger(RequestId::new(), ledger(name)?, UnixMillis::now())?;
    }
    assert!(matches!(
        admit(&store, ProjectId::DEFAULT),
        Err(ref error) if error.is_busy()
    ));
    assert!(matches!(admit(&store, other.id), Err(ref error) if error.is_busy()));
    Ok(())
}

#[test]
fn test_an_expired_receipt_frees_its_request_id_and_its_place_in_the_history() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team-a"), UnixMillis::from_ms(1))?;
    store.set_scope(Scope::Project(team.id));
    let reused = RequestId::new();
    let first = store.create_ledger(reused, ledger("first")?, UnixMillis::now())?;
    assert!(
        store
            .create_ledger(reused, ledger("second")?, UnixMillis::now())
            .is_err()
    );
    let now = UnixMillis::now();
    let count = |store: &ControllerStore, project| {
        receipts::count(
            &store.connection,
            RequestKind::Ledger,
            Scope::Project(project),
            now,
        )
    };
    assert_eq!(count(&store, team.id)?, 1);
    assert_eq!(count(&store, ProjectId::DEFAULT)?, 0);
    assert!(
        receipts::ensure_capacity(
            &store.connection,
            RequestKind::Ledger,
            Scope::Project(team.id),
            0,
            1,
            now
        )
        .is_err()
    );
    receipts::ensure_capacity(
        &store.connection,
        RequestKind::Ledger,
        Scope::All,
        0,
        1,
        now,
    )?;

    // Age every receipt past the window.
    let tx = store.connection.write()?;
    tx.execute("UPDATE requests SET created_at = 0", [])?;
    tx.commit()?;
    assert_eq!(count(&store, team.id)?, 0);
    let tx = store.connection.write()?;
    receipts::prune(&tx, now)?;
    tx.commit()?;
    let second = store.create_ledger(reused, ledger("second")?, UnixMillis::now())?;
    assert_ne!(second.id, first.id);
    let rows = records::count(&store.connection, "SELECT COUNT(*) FROM requests", [])?;
    assert_eq!(rows, 1);
    Ok(())
}

#[test]
fn test_a_suspended_project_admits_no_compute_until_resumed() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(&request("team"), UnixMillis::from_ms(1))?;
    let suspension = Suspension {
        suspended_at: UnixMillis::from_ms(2),
        reason: None,
        until: None,
        stopped: Vec::new(),
    };
    store.set_suspension(team.id, Some(suspension))?;
    store.set_scope(Scope::Project(team.id));
    let refused = store.create_instance(new_instance(RequestId::new(), testing::spec("app")));
    assert!(
        matches!(&refused, Err(error) if error.category() == Category::Conflict && error.to_string().contains("suspended")),
        "{refused:?}"
    );
    store.set_suspension(team.id, None)?;
    store.create_instance(new_instance(RequestId::new(), testing::spec("app")))?;
    assert!(store.set_suspension(ProjectId::DEFAULT, None).is_err());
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
fn test_a_purge_records_what_holds_it_up() -> Result {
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
    let blocked = store
        .find_project(team.id)?
        .removal
        .and_then(|removal| removal.blocked);
    assert!(
        blocked
            .as_deref()
            .is_some_and(|reason| reason.starts_with("ledger")),
        "{blocked:?}"
    );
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
fn test_a_project_with_only_keys_is_not_empty_and_a_purge_removes_what_names_secrets() -> Result {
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
    let refused = store.remove_project(project);
    assert!(
        matches!(&refused, Err(error) if error.to_string().contains("KMS keys orders")),
        "{refused:?}"
    );

    store.put_secret(
        RequestId::new(),
        &keyring,
        "registry",
        None,
        b"password",
        UnixMillis::from_ms(1),
    )?;
    store.put_registry_login(&Valid::create(RegistryLogin {
        registry: "registry.example".into(),
        username: "robot".into(),
        secret: "registry".parse()?,
    })?)?;
    store.set_scope(Scope::All);
    store.begin_project_removal(project, RequestId::new(), UnixMillis::from_ms(2))?;
    assert_eq!(purge_pass(&mut store, 10)?.len(), 1);
    assert_eq!(store.list_kms_keys()?, [] as [KmsKey; 0]);
    assert_eq!(store.list_registry_logins()?, [] as [RegistryLogin; 0]);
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
    // Names repeat in other parents, and a project needs its parent.
    child(&mut store, "y/acme", None)?;
    assert!(child(&mut store, "z/acme", None).is_err());
    assert_eq!(shop.path, "x/acme/shop");
    assert_eq!(shop.parent, Some(acme.id));
    assert_eq!(acme.parent, Some(x.id));
    child(&mut store, "x/acme/shop/a", None)?;
    child(&mut store, "x/acme/shop/a/b", None)?;
    assert!(child(&mut store, "x/acme/shop/a/b/c", None).is_err());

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
    // A caller of a project creates only below it.
    child(&mut store, "acme/blog", None)?;
    assert!(child(&mut store, "sibling", None).is_err());
    store.set_home(None);
    assert_eq!(store.find_project("x/acme/blog")?.parent, Some(acme.id));

    // A project with children is not removed.
    assert!(store.remove_project(acme.id).is_err());
    Ok(())
}

#[test]
fn test_a_limit_counts_the_whole_subtree_and_hides_levels_above_the_caller() -> Result {
    let mut store = testing::store()?;
    let x = limited(&mut store, "x", vec![(Limit::Instances, Some(2))])?;
    let acme = child(&mut store, "x/acme", None)?;
    let shop = child(&mut store, "x/acme/shop", None)?;
    store.set_scope(Scope::Project(x.id));
    store.create_instance(new_instance(RequestId::new(), testing::small_spec("a")))?;
    store.set_scope(Scope::Project(shop.id));
    store.create_instance(new_instance(RequestId::new(), testing::small_spec("b")))?;
    let message =
        refused(store.create_instance(new_instance(RequestId::new(), testing::small_spec("c"))))?;
    assert!(
        message.contains("project x uses 2 of 2 instances, counting the projects below it"),
        "{message}"
    );
    assert_eq!(store.project_usage(x.id)?.get(Limit::Instances), 2);
    assert_eq!(store.project_usage(acme.id)?.get(Limit::Instances), 1);

    // A caller in `x/acme` learns that a parent is full, not which or how.
    store.set_home(Some(acme.id));
    let message =
        refused(store.create_instance(new_instance(RequestId::new(), testing::small_spec("c"))))?;
    assert!(
        message.starts_with("a parent project has no room"),
        "{message}"
    );
    assert!(!message.contains("x "), "{message}");
    Ok(())
}

#[test]
fn test_a_project_sells_profiles_to_its_children_within_its_own_terms() -> Result {
    let mut store = testing::store()?;
    let x = limited(&mut store, "x", vec![(Limit::Vcpus, Some(8))])?;
    let small = ProfileUpdate {
        limits: LimitsUpdate {
            limits: vec![(Limit::Vcpus, Some(2))],
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(Some(x.id), &testing::valid_name("small"), &small)?;
    let big = ProfileUpdate {
        limits: LimitsUpdate {
            limits: vec![(Limit::Vcpus, Some(16))],
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    assert!(
        store
            .put_profile(Some(x.id), &testing::valid_name("big"), &big)
            .is_err()
    );

    // A child names a profile of its parent, never one of the cluster's.
    assert!(child(&mut store, "x/acme", Some("x")).is_err());
    let acme = child(&mut store, "x/acme", Some("small"))?;
    let terms = store.project_terms(acme.id)?;
    assert_eq!(terms.levels.len(), 2);
    assert_eq!(terms.limit(Limit::Vcpus), Some(2));
    // Without a profile of its own, a child lives within its parent's terms.
    let blog = child(&mut store, "x/blog", None)?;
    assert_eq!(store.project_terms(blog.id)?.limit(Limit::Vcpus), Some(8));
    assert!(matches!(
        store.remove_profile(Some(x.id), "small"),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let names: Vec<_> = store
        .list_profiles(Some(x.id))?
        .profiles
        .into_iter()
        .map(|profile| profile.name)
        .collect();
    assert_eq!(names, ["small"]);
    Ok(())
}

#[test]
fn test_suspending_a_project_suspends_its_subtree() -> Result {
    let mut store = testing::store()?;
    let x = child(&mut store, "x", None)?;
    let acme = child(&mut store, "x/acme", None)?;
    store.set_scope(Scope::Project(acme.id));
    let app = store
        .create_instance(new_instance(RequestId::new(), testing::spec("app")))?
        .instance;
    store.set_scope(Scope::All);
    let transition = store.suspend_project(x.id, UnixMillis::from_ms(2), None)?;
    assert_eq!(transition.changed, ["app"]);
    assert_eq!(store.find_instance(app.id)?.desired, DesiredState::Stopped);
    store.set_scope(Scope::Project(acme.id));
    let refused = store.create_instance(new_instance(RequestId::new(), testing::spec("other")));
    assert!(
        matches!(&refused, Err(error) if error.category() == Category::Conflict && error.to_string().contains("suspended")),
        "{refused:?}"
    );
    Ok(())
}
