use capsid_core::testing::Result;
use capsid_model::{
    admission::{Failure, Target},
    event::{Kind, MAX_LIMIT},
    testing::valid_name,
};
use capsid_protocol::ContentDigest;
use serde_json::json;

use super::*;
use crate::{EventFilter, testing};

fn hook(mode: Mode) -> HookSpec {
    HookSpec {
        target: Target::Script {
            script: valid_name("check"),
        },
        operations: [Operation::Deploy].into(),
        mode,
        timeout_ms: 1_000,
        failure: Failure::Deny,
    }
}

#[test]
fn test_hooks_run_from_the_project_up_mutating_first() -> Result {
    let mut store = testing::store()?;
    let platform = testing::project(&mut store, "platform")?;
    let team = testing::project(&mut store, "platform/team")?;
    store.set_scope(Scope::Project(platform));
    store.put_hook(&valid_name("policy"), Valid::create(hook(Mode::Validate))?)?;
    store.put_hook(&valid_name("inject"), Valid::create(hook(Mode::Mutate))?)?;
    store.put_hook(
        &valid_name("runs-only"),
        Valid::create(HookSpec {
            operations: [Operation::Run].into(),
            ..hook(Mode::Validate)
        })?,
    )?;
    store.set_scope(Scope::Project(team));
    store.put_hook(&valid_name("labels"), Valid::create(hook(Mode::Validate))?)?;
    store.put_hook(&valid_name("defaults"), Valid::create(hook(Mode::Mutate))?)?;

    let order: Vec<(String, String)> = store
        .admission_hooks(Operation::Deploy)?
        .into_iter()
        .map(|entry| (entry.project, entry.hook.name.to_string()))
        .collect();
    let expected = [
        ("platform/team", "defaults"),
        ("platform", "inject"),
        ("platform/team", "labels"),
        ("platform", "policy"),
    ];
    assert_eq!(
        order,
        expected.map(|(project, name)| (project.to_owned(), name.to_owned()))
    );
    assert_eq!(store.project_path()?, "platform/team");

    // The team sees and removes only its own hooks; the platform's still run.
    let listed: Vec<Name> = store.list_hooks()?.into_iter().map(|h| h.name).collect();
    assert_eq!(listed, ["defaults", "labels"]);
    let error = store
        .remove_hook("policy")
        .err()
        .ok_or("expected an error")?;
    assert!(error.is_not_found(), "{error}");
    store.remove_hook("labels")?;
    assert_eq!(store.admission_hooks(Operation::Deploy)?.len(), 3);
    Ok(())
}

#[test]
fn test_a_project_being_purged_takes_no_hook() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    store.set_scope(Scope::Project(team));
    let kept = store.put_hook(&valid_name("kept"), Valid::create(hook(Mode::Validate))?)?;
    store.begin_project_removal(team, RequestId::new(), UnixMillis::from_ms(2))?;

    let error = store
        .put_hook(&valid_name("late"), Valid::create(hook(Mode::Validate))?)
        .err()
        .ok_or("expected an error")?;
    assert!(error.to_string().contains("is being purged"), "{error}");
    assert_eq!(store.remove_hook(kept.id)?, kept);
    Ok(())
}

#[test]
fn test_an_admission_keeps_its_spec_failures_and_an_event() -> Result {
    let mut store = testing::store()?;
    let check = store.put_hook(&valid_name("check"), Valid::create(hook(Mode::Validate))?)?;
    let request = RequestId::new();
    assert_eq!(store.find_admitted(request)?, None);

    let admitted = Admitted {
        operation: Operation::Deploy,
        submitted: ContentDigest::of(b"{}"),
        spec: json!({"name": "web"}),
    };
    let failed = Outcome {
        hook: valid_name("check"),
        project: "default".into(),
        decision: Decision::Failed {
            reason: "timed out\nafter 1s".into(),
            allowed: true,
        },
    };
    let wall = UnixMillis::from_ms(42);
    store.record_admission(
        request,
        Some("web".into()),
        Some(&admitted),
        &[(check.id, failed.clone())],
        wall,
    )?;
    assert_eq!(store.find_admitted(request)?, Some(admitted));
    let hook = store.list_hooks()?.remove(0);
    let failure = hook.last_failure.ok_or("expected a failure")?;
    assert_eq!(
        (failure.at, failure.reason.as_str()),
        (wall, "timed out after 1s")
    );

    // An admission that only allowed writes no event.
    let allowed = Outcome {
        decision: Decision::Allowed,
        ..failed
    };
    store.record_admission(RequestId::new(), None, None, &[(check.id, allowed)], wall)?;
    let page = store.list_events(&EventFilter {
        scope: Scope::All,
        after: None,
        kinds: vec![Kind::Admission],
        name: None,
        limit: MAX_LIMIT,
    })?;
    assert_eq!(page.events.len(), 1);
    assert_eq!(page.events[0].state, "admitted");
    assert_eq!(page.events[0].object, request.to_string());
    Ok(())
}
