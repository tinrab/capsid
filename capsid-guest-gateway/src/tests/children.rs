use capsid_authority::Authority;
use capsid_cluster_registry::testing::online_worker;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, RequestId, Valid, ledger, time::UnixMillis};
use capsid_placement::node::Capability;
use capsid_store::{
    ChildDefinition, ControllerStore, Parent,
    testing::{
        candidate,
        children::{bind, budget, child, parent},
        node, valid_name,
    },
};

use super::*;

#[test]
fn test_commands_reach_only_a_parents_own_running_children_in_their_current_attempt() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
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
    let definition = ChildDefinition::create(Parent::Instance(&parent), child("worker")?)?;
    let worker = store
        .spawn_child(
            Parent::Instance(&parent),
            RequestId::new(),
            definition,
            UnixMillis::now(),
        )?
        .workload;
    let instance = bind(&mut store, &worker, None)?;
    let mut report = candidate(instance.worker).report;
    report.capabilities.insert(Capability::Attachments);
    online_worker(&state, &store, report)?;
    let command = |name: &str, attempt| GuestCall {
        instance: parent.id,
        attempt: parent.attempt,
        script: None,
        operation: GuestOperation::Child(ChildOperation::Exec {
            name: name.into(),
            replica: 0,
            attempt,
            request: RequestId::new(),
            argv: Some(vec!["/bin/true".into()]),
        }),
    };
    let refusal = |store: &mut ControllerStore, call: &GuestCall| match execute(
        &state,
        store,
        &Keyring::default(),
        node(),
        call,
        UnixMillis::from_ms(1000),
    ) {
        Err(error) if error.category() == Category::Conflict => "conflict",
        Err(error) if error.category() == Category::NotFound => "not_found",
        Err(_) => "other error",
        Ok(_) => "accepted",
    };
    // Another sandbox's workload is not a child of this parent.
    assert_eq!(
        refusal(&mut store, &command("coordinator", None)),
        "not_found"
    );
    // A replica that has not booted has no VM to run a command in.
    assert_eq!(refusal(&mut store, &command("worker", None)), "conflict");
    // A command pinned to an earlier attempt is refused, never rerun.
    let stale = AttemptId::new();
    assert_ne!(stale, instance.attempt);
    assert_eq!(
        refusal(&mut store, &command("worker", Some(stale))),
        "conflict"
    );
    Ok(())
}
