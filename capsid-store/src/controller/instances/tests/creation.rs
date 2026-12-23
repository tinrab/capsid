use capsid_core::Category;

use super::*;
use crate::testing::new_instance;

#[test]
fn test_named_creation_pins_resolution_and_input_after_reopen_and_removal() -> Result {
    let directory = tempfile::tempdir()?;
    let path = StateRoot::new(directory.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let request = RequestId::new();
    let input = named("original")?;
    let original =
        store.create_instance(new_instance(request, spec("original")).run(input.clone()))?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    drop(store);
    let mut reopened = ControllerStore::open(&Authority::isolated(&path)?)?;
    let retry = reopened
        .replay_create_run(request, &input.run)?
        .ok_or("missing creation")?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.instance.attempt, original.instance.attempt);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert_eq!(retry.instance.creation_input.as_ref(), Some(&input));
    // The transactional recheck must also ignore a newly resolved image.
    let mut changed_resolution = spec("original");
    changed_resolution.image = testing::image_id('f');
    let mut changed_selection = input.clone();
    changed_selection.manifest = capsid_protocol::ContentDigest::read(b"new manifest".as_slice())?;
    let retried = reopened
        .create_instance(new_instance(request, changed_resolution).run(changed_selection))?;
    assert_eq!(retried.instance.spec, original.instance.spec);
    assert_eq!(retried.instance.creation_input.as_ref(), Some(&input));
    let mut different = input.run.clone();
    different.launch.user = Some("0".to_owned());
    assert!(matches!(
        reopened.replay_create_run(request, &different),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        reopened.replay_create_instance(request, &original.instance.spec),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(reopened.list_instances()?, []);
    Ok(())
}

#[test]
fn test_creation_retry_survives_database_reopen_without_allocating_another_attempt() -> Result {
    let dir = tempfile::tempdir()?;
    let path = StateRoot::new(dir.path()).controller_db();
    let request = RequestId::new();
    let first = ControllerStore::open(&Authority::isolated(&path)?)?
        .create_instance(new_instance(request, spec("hello")))?;
    let mut reopened = ControllerStore::open(&Authority::isolated(&path)?)?;
    let retry = reopened.create_instance(new_instance(request, spec("hello")))?;
    assert_eq!(
        (
            first.instance.id,
            first.instance.attempt,
            first.operation.id
        ),
        (
            retry.instance.id,
            retry.instance.attempt,
            retry.operation.id
        )
    );
    assert_eq!(reopened.list_instances()?.len(), 1);
    assert!(matches!(
        reopened.create_instance(new_instance(request, spec("other"))),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}
