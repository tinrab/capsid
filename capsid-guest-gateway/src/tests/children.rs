use capsid_authority::Authority;
use capsid_host::StateLayout;
use capsid_model::{AttemptId, Category, RequestId, Valid, time::UnixMillis};
use capsid_store::{
    ChildDefinition, ControllerStore,
    testing::{
        Result,
        children::{bind, budget, child, parent},
        valid_name,
    },
};

use super::*;

#[test]
fn test_commands_reach_only_a_parents_own_running_children_in_their_current_attempt() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    store.create_ledger(
        RequestId::new(),
        Valid::create(capsid_model::ledger::Spec {
            name: valid_name("results"),
            limits: Default::default(),
        })?,
    )?;
    let parent = parent(&mut store, Some(budget()))?;
    let definition = ChildDefinition::create(&parent, child("worker")?)?;
    let worker = store
        .spawn_child(
            &parent,
            RequestId::new(),
            definition,
            None,
            UnixMillis::now(),
        )?
        .workload;
    let instance = bind(&mut store, &worker, None)?;
    let command = |name: &str, attempt| GuestCall {
        instance: parent.id,
        attempt: parent.attempt,
        operation: GuestOperation::Child(ChildOperation::Exec {
            name: name.into(),
            replica: 0,
            attempt,
            request: RequestId::new(),
            argv: Some(vec!["/bin/true".into()]),
        }),
    };
    let refusal = |store: &mut ControllerStore, call: &GuestCall| match execute(
        root.path(),
        store,
        &Keyring::default(),
        None,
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
