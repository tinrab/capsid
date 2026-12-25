use std::slice;

use capsid_core::testing::Result;
use capsid_host::secret::Keyring;
use capsid_model::{
    AttemptId, ProjectId, RequestId, Valid, event, ledger,
    script::{
        EVENT_LEASE_MS, EventClaim, EventLease, HOST_WORKLOAD, HostSettings, Module, ModuleKind,
        Spec, Version, VersionState,
    },
    time::UnixMillis,
    workload::Lifecycle,
};

use crate::{
    ControllerStore, EventFilter, HostChange,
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
    assert_eq!(
        testing::event_states(&store, event::Kind::ScriptVersion)?,
        ["validating", "ready", "validating", "failed"]
    );

    let loaded = store.load_script_version(&Keyring::default(), first.id.clone())?;
    assert_eq!(loaded.script.as_str(), "hello");
    assert_eq!(loaded.env.get("GREETING").map(String::as_str), Some("hi"));
    assert_eq!(loaded.modules.len(), 1);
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
    let version = store.deploy_script(
        RequestId::new(),
        Valid::create(bound)?,
        modules("two"),
        UnixMillis::from_ms(0),
    )?;
    let loaded = store.load_script_version(&Keyring::default(), version.id)?;
    assert_eq!(loaded.buckets.get("FILES"), Some(&files));
    assert!(
        store.remove_bucket("files").is_err(),
        "a bucket a script binds was removed"
    );

    store.remove_script("hello")?;
    store.remove_bucket("files")?;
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
    assert_eq!(revision.spec, HostSettings::default().workload()?.template);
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
            .deploy_workload(RequestId::new(), Valid::create(settings.workload()?)?, now)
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
