use capsid_core::Category;

use super::*;
use crate::testing::new_instance;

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
