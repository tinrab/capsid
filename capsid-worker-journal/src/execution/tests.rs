use capsid_model::{CheckpointId, RequestId};

use crate::execution::*;

#[test]
fn test_a_workers_checkpoint_copy_gives_way_to_a_record_that_asks_for_the_next_step() {
    let record = |state, export| Checkpoint {
        created_by: None,
        project: capsid_model::ProjectId::DEFAULT,
        last_error: None,
        id: CheckpointId::from_uuid(uuid::Uuid::nil()),
        name: None,
        instance: InstanceId::new(),
        source_attempt: AttemptId::new(),
        create_request: RequestId::new(),
        state,
        manifest: None,
        restores: Vec::new(),
        export,
        in_place: false,
    };
    let captured = record(State::Captured, None);
    assert!(continues(&record(State::Creating, None), &captured));
    assert!(!continues(
        &record(State::Ready, Some(Export::Requested)),
        &captured
    ));
    assert!(!continues(&record(State::Deleting, None), &captured));
    assert!(continues(
        &record(State::Deleting, None),
        &record(State::Deleted, None)
    ));
}
