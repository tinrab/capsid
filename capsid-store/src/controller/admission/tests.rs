use capsid_core::testing::Result;
use capsid_model::{
    admission::{Failure, Target},
    testing::valid_name,
};

use super::*;
use crate::testing;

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
