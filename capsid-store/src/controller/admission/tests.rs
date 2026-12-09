use capsid_model::{
    admission::{Failure, Target},
    event::{Kind, MAX_LIMIT},
    project::CreateRequest,
};
use capsid_protocol::ContentDigest;
use serde_json::json;

use super::*;
use crate::{EventFilter, testing};

fn hook(mode: Mode) -> HookSpec {
    HookSpec {
        target: Target::Script {
            script: "check".into(),
        },
        operations: [Operation::Deploy].into(),
        mode,
        timeout_ms: 1_000,
        failure: Failure::Deny,
    }
}

fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
    Ok(store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: path.into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::now(),
        )?
        .id)
}

#[test]
fn test_hooks_run_from_the_project_up_mutating_first() -> capsid_core::testing::Result {
    let mut store = testing::store()?;
    let platform = project(&mut store, "platform")?;
    let team = project(&mut store, "platform/team")?;
    store.set_scope(Scope::Project(platform));
    store.put_hook("policy", hook(Mode::Validate))?;
    store.put_hook("inject", hook(Mode::Mutate))?;
    store.put_hook(
        "runs-only",
        HookSpec {
            operations: [Operation::Run].into(),
            ..hook(Mode::Validate)
        },
    )?;
    store.set_scope(Scope::Project(team));
    store.put_hook("labels", hook(Mode::Validate))?;
    store.put_hook("defaults", hook(Mode::Mutate))?;

    let order: Vec<(String, String)> = store
        .admission_hooks(Operation::Deploy)?
        .into_iter()
        .map(|entry| (entry.project, entry.hook.name))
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
    let listed: Vec<String> = store.list_hooks()?.into_iter().map(|h| h.name).collect();
    assert_eq!(listed, ["defaults", "labels"]);
    let error = store
        .remove_hook("policy")
        .err()
        .ok_or("expected an error")?;
    assert!(matches!(error, StoreError::NotFound { .. }), "{error}");
    store.remove_hook("labels")?;
    assert_eq!(store.admission_hooks(Operation::Deploy)?.len(), 3);
    Ok(())
}

#[test]
fn test_an_admission_keeps_its_spec_failures_and_an_event() -> capsid_core::testing::Result {
    let mut store = testing::store()?;
    let check = store.put_hook("check", hook(Mode::Validate))?;
    let request = RequestId::new();
    assert_eq!(store.find_admitted(request)?, None);

    let admitted = Admitted {
        operation: Operation::Deploy,
        submitted: ContentDigest::of(b"{}"),
        spec: json!({"name": "web"}),
    };
    let failed = Outcome {
        hook: "check".into(),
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
