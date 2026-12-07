use capsid_model::{
    RequestId, Valid,
    script::{
        CronClaim, MAX_VERSIONS, Module, ModuleKind, ScriptState, Spec, Version, VersionState,
    },
    time::UnixMillis,
};

use crate::{
    ControllerStore,
    testing::{Result, store},
};

fn spec() -> Result<Valid<Spec>> {
    let spec: Spec = serde_json::from_value(serde_json::json!({
        "name": "hello",
        "main": "index.js",
        "routes": [{"path": "/"}],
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
    let view = store.script_host_view()?;
    assert_eq!(view.len(), 1);
    assert_eq!(view[0].active, None);
    assert_eq!(view[0].validating, std::slice::from_ref(&first.id));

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

    let loaded = store.load_script_version(None, first.id.clone())?;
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

    let rolled = store.rollback_script("hello", None, UnixMillis::from_ms(30))?;
    assert_eq!(rolled.active, Some(first.id.clone()));
    assert!(
        store
            .rollback_script("hello", None, UnixMillis::from_ms(40))
            .is_err()
    );
    let forward = store.rollback_script("hello", Some(2), UnixMillis::from_ms(50))?;
    assert_eq!(forward.active, Some(second.id.clone()));

    let pending = deploy(&mut store, "three")?;
    assert!(
        store
            .rollback_script("hello", Some(pending.number), UnixMillis::from_ms(60))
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
    assert!(store.load_script_version(None, first.id).is_err());
    let again = deploy(&mut store, "one")?;
    assert_eq!(again.number, 1);
    assert_ne!(store.find_script("hello")?.id, removed.id);
    Ok(())
}
