use super::*;

fn named(name: &str) -> Result<NamedCreation> {
    Ok(NamedCreation {
        run: RunSpec {
            name: valid_name(name),
            auto_remove: false,
            launch: Launch::new(Source::Image("local-name".to_owned())),
        },
        manifest: cell_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}

#[test]
fn test_named_creation_pins_resolution_and_input_after_reopen_and_removal() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let input = named("original")?;
    let original =
        store.create_instance(NewInstance::new(request, spec("original")).run(input.clone()))?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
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
    changed_resolution.image = crate::testing::image_id('f');
    let mut changed_selection = input.clone();
    changed_selection.manifest = cell_protocol::ContentDigest::read(b"new manifest".as_slice())?;
    let retried = reopened
        .create_instance(NewInstance::new(request, changed_resolution).run(changed_selection))?;
    assert_eq!(retried.instance.spec, original.instance.spec);
    assert_eq!(retried.instance.creation_input.as_ref(), Some(&input));
    let mut different = input.run.clone();
    different.launch.user = Some("0".to_owned());
    assert!(matches!(
        reopened.replay_create_run(request, &different),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        reopened.replay_create_instance(request, &original.instance.spec),
        Err(StoreError::Conflict(_))
    ));
    assert!(reopened.list_instances()?.is_empty());
    Ok(())
}

#[test]
fn test_creation_retry_survives_database_reopen_without_allocating_another_attempt() -> Result {
    let dir = tempfile::tempdir()?;
    let path = dir.path().controller_db();
    let request = RequestId::new();
    let first =
        ControllerStore::open(&path)?.create_instance(NewInstance::new(request, spec("hello")))?;
    let mut reopened = ControllerStore::open(&path)?;
    let retry = reopened.create_instance(NewInstance::new(request, spec("hello")))?;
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
        reopened.create_instance(NewInstance::new(request, spec("other"))),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}
