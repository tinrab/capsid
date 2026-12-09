use capsid_model::{CheckpointId, RequestId};

use crate::execution::*;

fn record(state: State, export: Option<Export>) -> Checkpoint {
    Checkpoint {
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
    }
}

#[test]
fn test_a_failed_capture_holds_its_running_source_until_the_next_command() {
    let failed = |source_running| State::Failed {
        error: "no room".into(),
        source_running,
    };
    assert!(holds_source(&record(State::Creating, None)));
    assert!(holds_source(&record(failed(true), None)));
    assert!(!holds_source(&record(failed(false), None)));
    assert!(!holds_source(&record(State::Captured, None)));
    // A command sent again before the controller heard of the failure keeps it.
    assert!(continues(
        &record(State::Creating, None),
        &record(failed(true), None)
    ));
}

#[test]
fn test_a_workers_checkpoint_copy_gives_way_to_a_record_that_asks_for_the_next_step() {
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
