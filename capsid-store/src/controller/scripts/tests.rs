use std::slice;

use capsid_core::{testing::Result, units::HOUR_MS};
use capsid_host::secret::Keyring;
use capsid_model::{
    AttemptId, NodeId, ProjectId, RequestId, Valid,
    cluster::Labels,
    durable::ClassSpec,
    event, ledger,
    profile::{Ceiling, LimitsUpdate, ProfileUpdate},
    script::{
        CronClaim, EVENT_LEASE_MS, EventClaim, EventLease, HOST_WORKLOAD, HostSettings,
        MAX_VERSIONS, MeterReport, Module, ModuleKind, ScriptMeter, ScriptState, Spec, Version,
        VersionState,
    },
    time::UnixMillis,
    usage::{Meter, Query},
    workload::Lifecycle,
};

use crate::{
    ControllerStore, EventFilter, HostChange, WorkerContact,
    controller::ledgers::ledger_routes,
    scope::Scope,
    testing::{self, scripts::script_host_replica, store},
};

fn spec() -> Result<Valid<Spec>> {
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "hello",
        "main": "index.js",
        "vars": {"GREETING": "hi"},
        "crons": ["* * * * *"],
    }))?;
    Ok(Valid::create(spec)?)
}

fn modules(body: &str) -> Vec<Module> {
    vec![Module {
        name: "index.js".to_owned(),
        kind: ModuleKind::Esm,
        source: format!("export default {{ fetch() {{ return new Response({body:?}); }} }}"),
    }]
}

fn deploy_as(store: &mut ControllerStore, request: RequestId, body: &str) -> Result<Version> {
    Ok(store.deploy_script(request, spec()?, modules(body), UnixMillis::from_ms(0))?)
}

fn deploy(store: &mut ControllerStore, body: &str) -> Result<Version> {
    deploy_as(store, RequestId::new(), body)
}

#[test]
fn test_a_deploy_waits_for_a_script_host_before_it_is_active() -> Result {
    let mut store = store()?;
    let first = deploy(&mut store, "one")?;
    assert_eq!(first.state, VersionState::Validating);
    assert_eq!(first.number, 1);
    let view = store.script_host_view(AttemptId::new())?.scripts;
    assert_eq!(view.len(), 1);
    assert_eq!(view[0].active, None);
    assert_eq!(view[0].validating, slice::from_ref(&first.id));

    store.observe_script_version(first.id.clone(), None, UnixMillis::from_ms(10))?;
    let script = store.find_script("hello")?;
    assert_eq!(script.active, Some(first.id.clone()));
    assert_eq!(script.cron_slots, vec![UnixMillis::from_ms(10)]);

    // A version that fails to load leaves the active one serving.
    let broken = deploy(&mut store, "two")?;
    store.observe_script_version(
        broken.id,
        Some("SyntaxError".to_owned()),
        UnixMillis::from_ms(20),
    )?;
    let inspection = store.inspect_script("hello")?;
    assert_eq!(inspection.script.active, Some(first.id.clone()));
    assert_eq!(inspection.versions[1].state, VersionState::Failed);
    assert_eq!(inspection.versions[1].error.as_deref(), Some("SyntaxError"));

    let loaded = store.load_script_version(&Keyring::default(), first.id.clone())?;
    assert_eq!(loaded.script.as_str(), "hello");
    assert_eq!(loaded.env.get("GREETING").map(String::as_str), Some("hi"));
    assert_eq!(loaded.modules.len(), 1);
    Ok(())
}

#[test]
fn test_a_redeploy_and_a_replay_return_the_same_version() -> Result {
    let mut store = store()?;
    let request = RequestId::new();
    let first = deploy_as(&mut store, request, "one")?;
    let replayed = deploy_as(&mut store, request, "one")?;
    assert_eq!(first.id, replayed.id);
    assert!(deploy_as(&mut store, request, "other").is_err());
    let again = deploy(&mut store, "one")?;
    assert_eq!(again.id, first.id);
    assert_eq!(store.inspect_script("hello")?.versions.len(), 1);
    Ok(())
}

#[test]
fn test_a_rollback_activates_an_earlier_ready_version() -> Result {
    let mut store = store()?;
    let first = deploy(&mut store, "one")?;
    store.observe_script_version(first.id.clone(), None, UnixMillis::from_ms(10))?;
    let second = deploy(&mut store, "two")?;
    store.observe_script_version(second.id.clone(), None, UnixMillis::from_ms(20))?;
    assert_eq!(store.find_script("hello")?.active, Some(second.id.clone()));

    let back = RequestId::new();
    let rolled = store.rollback_script(back, "hello", None, UnixMillis::from_ms(30))?;
    assert_eq!(rolled.active, Some(first.id.clone()));
    assert!(
        store
            .rollback_script(RequestId::new(), "hello", None, UnixMillis::from_ms(40))
            .is_err()
    );
    let forward =
        store.rollback_script(RequestId::new(), "hello", Some(2), UnixMillis::from_ms(50))?;
    assert_eq!(forward.active, Some(second.id.clone()));
    // A retry of the first rollback doesn't go back again.
    let retried = store.rollback_script(back, "hello", None, UnixMillis::from_ms(55))?;
    assert_eq!(retried.active, Some(second.id.clone()));
    assert!(
        store
            .rollback_script(back, "hello", Some(1), UnixMillis::from_ms(55))
            .is_err()
    );

    let pending = deploy(&mut store, "three")?;
    assert!(
        store
            .rollback_script(
                RequestId::new(),
                "hello",
                Some(pending.number),
                UnixMillis::from_ms(60)
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_script_keeps_a_bounded_number_of_versions() -> Result {
    let mut store = store()?;
    let first = deploy(&mut store, "0")?;
    store.observe_script_version(first.id.clone(), None, UnixMillis::from_ms(10))?;
    for index in 1..=MAX_VERSIONS + 2 {
        deploy(&mut store, &index.to_string())?;
    }
    let inspection = store.inspect_script("hello")?;
    assert_eq!(inspection.versions.len(), MAX_VERSIONS);
    // The active version stays, however old.
    assert!(
        inspection
            .versions
            .iter()
            .any(|version| version.id == first.id)
    );
    Ok(())
}

#[test]
fn test_a_cron_slot_is_claimed_once() -> Result {
    let mut store = store()?;
    let first = deploy(&mut store, "one")?;
    store.observe_script_version(first.id.clone(), None, UnixMillis::from_ms(60_000))?;
    let claim = CronClaim {
        cron: 0,
        slot: UnixMillis::from_ms(120_000),
    };
    let now = UnixMillis::from_ms(120_500);
    assert!(store.claim_script_cron("hello", &claim, now)?);
    assert!(!store.claim_script_cron("hello", &claim, now)?);
    let old = CronClaim {
        cron: 0,
        slot: UnixMillis::from_ms(60_000),
    };
    assert!(!store.claim_script_cron("hello", &old, now)?);
    let unknown = CronClaim {
        cron: 3,
        slot: UnixMillis::from_ms(180_000),
    };
    assert!(!store.claim_script_cron("hello", &unknown, UnixMillis::from_ms(180_000))?);
    let future = CronClaim {
        cron: 0,
        slot: UnixMillis::from_ms(10_000_000),
    };
    assert!(store.claim_script_cron("hello", &future, now).is_err());
    Ok(())
}

#[test]
fn test_a_removed_script_frees_its_name_and_drops_its_versions() -> Result {
    let mut store = store()?;
    let first = deploy(&mut store, "one")?;
    let removed = store.remove_script("hello")?;
    assert_eq!(removed.state, ScriptState::Removed);
    assert!(store.list_scripts()?.is_empty());
    assert!(
        store
            .load_script_version(&Keyring::default(), first.id)
            .is_err()
    );
    let again = deploy(&mut store, "one")?;
    assert_eq!(again.number, 1);
    assert_ne!(store.find_script("hello")?.id, removed.id);
    Ok(())
}

#[test]
fn test_script_meters_count_each_report_once_and_a_spent_budget_refuses() -> Result {
    let mut store = store()?;
    let team = testing::limited_project(&mut store, "team", Vec::new())?;
    store.set_scope(Scope::Project(team.id));
    deploy(&mut store, "one")?;
    let start = UnixMillis::from_ms(100 * HOUR_MS);
    store.sample_usage(start, &Default::default())?;
    store.restrict_project(&LimitsUpdate {
        budgets: Some(vec!["script_invocations=10/day".parse()?]),
        ..LimitsUpdate::default()
    })?;

    let attempt = AttemptId::new();
    let report = MeterReport {
        sequence: 5,
        scripts: vec![ScriptMeter {
            script: "hello".parse()?,
            invocations: 6,
            cpu_ms: 40,
        }],
        objects: Vec::new(),
        sockets: Vec::new(),
        resets: Vec::new(),
    };
    store.report_script_meters(attempt, &report, start)?;
    // A host that did not hear the answer sends the same report again.
    store.report_script_meters(attempt, &report, start)?;
    let totals = store.usage_totals(Scope::Project(team.id), &Query::default())?;
    let total = |meter| {
        totals
            .iter()
            .find(|total| total.meter == meter)
            .map(|total| total.milli)
    };
    assert_eq!(total(Meter::ScriptInvocations), Some(6000));
    assert_eq!(total(Meter::ScriptCpuMs), Some(40_000));
    assert!(store.script_host_view(AttemptId::new())?.refused.is_none());

    let next = MeterReport {
        sequence: 6,
        ..report
    };
    store.report_script_meters(attempt, &next, start)?;
    let refused = store
        .script_host_view(AttemptId::new())?
        .refused
        .ok_or("the spent budget did not refuse")?;
    assert!(
        refused.contains("script_invocations") && refused.contains("its restriction"),
        "{refused}"
    );

    // The next day's period starts empty.
    store.sample_usage(start.after(24 * HOUR_MS), &Default::default())?;
    assert!(store.script_host_view(AttemptId::new())?.refused.is_none());
    Ok(())
}

#[test]
fn test_a_version_takes_the_profile_defaults_and_hosts_see_lower_ceilings() -> Result {
    let mut store = store()?;
    let team = testing::limited_project(&mut store, "team", Vec::new())?;
    let free = ProfileUpdate {
        limits: LimitsUpdate {
            ceilings: vec![(Ceiling::ScriptCpuMs, Some(50))],
            ..LimitsUpdate::default()
        },
        defaults: vec![(Ceiling::ScriptCpuMs, Some(10))],
        ..ProfileUpdate::default()
    };
    store.put_profile(None, "team", &free)?;
    store.set_scope(Scope::Project(team.id));
    let version = deploy(&mut store, "one")?;
    assert_eq!(version.limits.cpu_ms, 10);

    let mut greedy: Spec = spec()?.into_inner();
    greedy.limits.cpu_ms = Some(60);
    let refused = store.deploy_script(
        RequestId::new(),
        Valid::create(greedy)?,
        modules("two"),
        UnixMillis::from_ms(0),
    );
    assert!(refused.is_err());

    store.observe_script_version(version.id.clone(), None, UnixMillis::from_ms(1))?;
    store.restrict_project(&LimitsUpdate {
        ceilings: vec![(Ceiling::ScriptCpuMs, Some(5))],
        ..LimitsUpdate::default()
    })?;
    let view = store.script_host_view(AttemptId::new())?.scripts;
    assert_eq!(view[0].limits.map(|limits| limits.cpu_ms), Some(5));
    Ok(())
}

#[test]
fn test_a_deploy_binds_only_existing_durable_classes() -> Result {
    let mut store = store()?;
    let mut bound = spec()?.into_inner();
    bound.durables.insert("ROOMS".to_owned(), "rooms".parse()?);
    let refused = store.deploy_script(
        RequestId::new(),
        Valid::create(bound.clone())?,
        modules("one"),
        UnixMillis::from_ms(0),
    );
    assert!(refused.is_err(), "a binding to a missing class deployed");

    deploy(&mut store, "one")?;
    let rooms: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "rooms", "script": "hello", "export": "Room", "shards": 8
    }))?;
    let class = store.create_durable_class(
        RequestId::new(),
        Valid::create(rooms)?,
        None,
        UnixMillis::from_ms(0),
    )?;
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(bound)?,
        modules("two"),
        UnixMillis::from_ms(0),
    )?;
    let loaded = store.load_script_version(&Keyring::default(), version.id)?;
    let binding = loaded.durables.get("ROOMS").ok_or("ROOMS is not bound")?;
    assert_eq!(binding.id, class.id);
    assert_eq!(binding.class.as_str(), "rooms");
    assert_eq!(binding.shards, 8);

    // A class that another script backs can be bound too.
    let other: Spec =
        serde_json::from_value(serde_json::json!({"name": "other", "main": "index.js"}))?;
    store.deploy_script(
        RequestId::new(),
        Valid::create(other)?,
        modules("other"),
        UnixMillis::from_ms(0),
    )?;
    let lobby: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "lobby", "script": "other", "export": "Lobby"
    }))?;
    store.create_durable_class(
        RequestId::new(),
        Valid::create(lobby)?,
        None,
        UnixMillis::from_ms(0),
    )?;
    let mut foreign = spec()?.into_inner();
    foreign
        .durables
        .insert("LOBBY".to_owned(), "lobby".parse()?);
    store.deploy_script(
        RequestId::new(),
        Valid::create(foreign)?,
        modules("three"),
        UnixMillis::from_ms(0),
    )?;
    Ok(())
}

#[test]
fn test_a_deploy_binds_only_existing_buckets_which_it_keeps() -> Result {
    let mut store = store()?;
    let mut bound = spec()?.into_inner();
    bound.buckets.insert("FILES".to_owned(), "files".parse()?);
    let refused = store.deploy_script(
        RequestId::new(),
        Valid::create(bound.clone())?,
        modules("one"),
        UnixMillis::from_ms(0),
    );
    assert!(refused.is_err(), "a binding to a missing bucket deployed");

    let files = "files".parse()?;
    store.create_bucket(RequestId::new(), &files, UnixMillis::from_ms(0))?;
    assert!(!store.script_binds_bucket(store.project(), &files)?);
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(bound)?,
        modules("two"),
        UnixMillis::from_ms(0),
    )?;
    let loaded = store.load_script_version(&Keyring::default(), version.id)?;
    assert_eq!(loaded.buckets.get("FILES"), Some(&files));
    assert!(store.script_binds_bucket(store.project(), &files)?);
    assert!(
        store
            .remove_bucket("files", RequestId::new(), UnixMillis::from_ms(1))
            .is_err(),
        "a bucket a script binds was removed"
    );

    store.remove_script("hello")?;
    assert!(!store.script_binds_bucket(store.project(), &files)?);
    store.remove_bucket("files", RequestId::new(), UnixMillis::from_ms(1))?;
    Ok(())
}

#[test]
fn test_a_project_has_a_script_host_from_its_first_script_to_its_last() -> Result {
    let mut store = store()?;
    let now = UnixMillis::from_ms(0);
    assert!(store.reconcile_script_hosts(now)?.is_empty());
    assert_eq!(store.script_host()?.workload, None);

    deploy(&mut store, "one")?;
    let changes = store.reconcile_script_hosts(now)?;
    assert!(
        matches!(
            changes[..],
            [(ProjectId::DEFAULT, Ok(HostChange::Deployed))]
        ),
        "{changes:?}"
    );
    let workload = store.find_workload(HOST_WORKLOAD)?;
    assert_eq!(workload.script_host, Some(HostSettings::default()));
    assert_eq!(workload.desired_replicas, 1);
    assert_eq!(store.script_host()?.workload, Some(workload.id));
    let revision = store.find_workload_revision(workload.revision)?;
    assert_eq!(revision.spec, HostSettings::default().workload().template);
    // Nothing changed, so nothing is deployed again.
    assert!(store.reconcile_script_hosts(now)?.is_empty());

    // A replica of the host may load the project's scripts; others may not.
    let (_, replica) = script_host_replica(&mut store)?;
    let host = store.create_instance(replica)?.instance;
    assert!(host.script_host && store.is_script_host(host.id)?);
    let other = store
        .create_instance(testing::new_instance(
            RequestId::new(),
            testing::small_spec("web"),
        ))?
        .instance;
    assert!(!other.script_host && !store.is_script_host(other.id)?);

    // The project's settings reach the workload at the next reconciliation.
    let settings = HostSettings {
        replicas: 3,
        max_replicas: 5,
        memory_mib: 1024,
        ..HostSettings::default()
    };
    store.set_script_host(Valid::create(settings.clone())?)?;
    store.reconcile_script_hosts(now)?;
    let updated = store.find_workload(HOST_WORKLOAD)?;
    assert_eq!(updated.id, workload.id);
    assert_eq!(updated.script_host, Some(settings.clone()));
    assert_eq!(updated.desired_replicas, 3);
    let revision = store.find_workload_revision(updated.revision)?;
    assert_eq!(revision.spec.launch.resources.memory_mib, 1024);

    // Nobody else changes or removes it, or takes its name.
    assert!(
        store
            .remove_workload(HOST_WORKLOAD, RequestId::new(), false, now)
            .is_err()
    );
    assert!(
        store
            .scale_workload(HOST_WORKLOAD, RequestId::new(), 5, now)
            .is_err()
    );
    assert!(
        store
            .deploy_workload(RequestId::new(), Valid::create(settings.workload())?, now)
            .is_err()
    );

    // It goes with the last script.
    store.remove_script("hello")?;
    let changes = store.reconcile_script_hosts(now)?;
    assert!(
        matches!(changes[..], [(ProjectId::DEFAULT, Ok(HostChange::Removed))]),
        "{changes:?}"
    );
    assert_eq!(store.find_workload(updated.id)?.state, Lifecycle::Deleting);
    assert_eq!(store.script_host()?.workload, None);
    assert!(store.reconcile_script_hosts(now)?.is_empty());
    Ok(())
}

#[test]
fn test_a_script_durable_class_alone_keeps_a_script_host() -> Result {
    let mut store = store()?;
    let class: ClassSpec = serde_json::from_value(serde_json::json!({
        "name": "rooms", "script": "chat", "export": "Room"
    }))?;
    store.create_durable_class(
        RequestId::new(),
        Valid::create(class)?,
        None,
        UnixMillis::from_ms(0),
    )?;
    store.reconcile_script_hosts(UnixMillis::from_ms(0))?;
    assert!(store.script_host()?.workload.is_some());
    Ok(())
}

#[test]
fn test_one_host_delivers_a_scripts_events_from_the_newest_and_moves_their_cursor() -> Result {
    let mut store = store()?;
    let mut spec = spec()?.into_inner();
    spec.events = [event::Kind::Instance].into();
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(spec)?,
        modules("one"),
        UnixMillis::from_ms(0),
    )?;
    store.observe_script_version(version.id, None, UnixMillis::from_ms(10))?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(ledger::Spec {
            name: testing::valid_name("results"),
            max_mib: None,
            spread: None,
            keep_snapshots: None,
        })?,
        UnixMillis::now(),
    )?;
    testing::children::parent(&mut store, None)?;
    let newest = store
        .list_events(&EventFilter {
            scope: Scope::All,
            after: None,
            kinds: event::Kind::ALL.to_vec(),
            name: None,
            limit: 1_000,
        })?
        .next;

    let (first, second) = (AttemptId::new(), AttemptId::new());
    let now = UnixMillis::from_ms(1_000);
    let claim = EventClaim::default();
    let lease = store.claim_script_events("hello", first, &claim, now)?;
    assert_eq!(
        lease,
        EventLease {
            held: true,
            after: newest
        }
    );
    assert!(
        !store
            .claim_script_events("hello", second, &claim, now)?
            .held
    );

    let delivered = EventClaim {
        delivered: Some(newest + 3),
    };
    let moved = store.claim_script_events("hello", first, &delivered, now)?;
    assert_eq!(moved.after, newest + 3);

    // Once the lease lapses another host takes over, and what it claims to
    // have delivered before holding it moves nothing.
    let later = now.after(EVENT_LEASE_MS + 1);
    let ahead = EventClaim {
        delivered: Some(newest + 100),
    };
    let taken = store.claim_script_events("hello", second, &ahead, later)?;
    assert_eq!(
        taken,
        EventLease {
            held: true,
            after: newest + 3
        }
    );
    assert!(
        !store
            .claim_script_events("hello", first, &claim, later)?
            .held
    );

    // A version that declares no events ends the delivery.
    let quiet = deploy(&mut store, "two")?;
    store.observe_script_version(quiet.id, None, UnixMillis::from_ms(2_000))?;
    assert!(
        !store
            .claim_script_events("hello", second, &claim, later)?
            .held
    );
    assert_eq!(store.find_script("hello")?.delivery, None);
    Ok(())
}

#[test]
fn test_a_deploy_pins_the_ledgers_it_binds_and_its_hosts_get_their_routes() -> Result {
    let mut store = store()?;
    let mut bound = spec()?.into_inner();
    bound.ledgers.insert("TASKS".to_owned(), "tasks".parse()?);
    let refused = store.deploy_script(
        RequestId::new(),
        Valid::create(bound.clone())?,
        modules("one"),
        UnixMillis::from_ms(0),
    );
    assert!(refused.is_err(), "a binding to a missing ledger deployed");

    let ledger = store
        .create_ledger(
            RequestId::new(),
            Valid::create(ledger::Spec {
                name: "tasks".parse()?,
                max_mib: None,
                spread: None,
                keep_snapshots: None,
            })?,
            UnixMillis::now(),
        )?
        .id;
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(bound)?,
        modules("two"),
        UnixMillis::from_ms(0),
    )?;
    let loaded = store.load_script_version(&Keyring::default(), version.id)?;
    assert_eq!(loaded.ledgers["TASKS"].ledger, Some(ledger));
    assert!(
        store
            .remove_ledger("tasks", RequestId::new(), UnixMillis::now())
            .is_err(),
        "a ledger a script binds was removed"
    );

    // The worker of the project's script host calls the ledger.
    let keepers: Vec<WorkerContact> = (0..3)
        .map(|_| WorkerContact {
            node: NodeId::new(),
            online: true,
            silent_ms: 0,
            labels: Labels::default(),
            ingress: true,
        })
        .collect();
    store.assign_ledgers(UnixMillis::from_ms(0), &keepers)?;
    store.reconcile_script_hosts(UnixMillis::from_ms(0))?;
    let (_, replica) = script_host_replica(&mut store)?;
    let host = store.create_instance(replica)?.instance;
    let tx = store.connection.write()?;
    let (routes, _) = ledger_routes(&tx, host.worker)?;
    assert_eq!(routes.len(), 1);
    assert!(routes[0].call_only);
    let (routes, _) = ledger_routes(&tx, keepers[0].node)?;
    assert_eq!(routes[0].clients, vec![host.worker]);
    drop(tx);

    store.remove_script("hello")?;
    store.remove_ledger("tasks", RequestId::new(), UnixMillis::now())?;
    Ok(())
}
