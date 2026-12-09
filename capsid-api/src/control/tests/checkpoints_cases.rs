use super::*;

pub(super) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let target = || world.instance.id.to_string();
    cases.empty(
        &[route::CHECKPOINTS],
        dispatch(checkpoints::List, &mut world.core),
    )?;
    cases.hidden(
        &[route::CHECKPOINTS],
        dispatch(
            checkpoints::Create {
                request: checkpoint::CreateRequest {
                    request_id: RequestId::new(),
                    instance: target(),
                    name: None,
                },
            },
            &mut world.core,
        ),
    );
    let snapshot = || world.checkpoint.id.to_string();
    cases.hidden(
        &[route::CHECKPOINT],
        dispatch(checkpoints::Get { target: snapshot() }, &mut world.core),
    );
    cases.hidden(
        &[route::CHECKPOINT_RESTORE],
        dispatch(
            checkpoints::Restore {
                target: snapshot(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::CHECKPOINT_FORK],
        dispatch(
            checkpoints::Fork {
                target: snapshot(),
                request: ForkRequest {
                    request_id: RequestId::new(),
                    name: valid_name("fork"),
                    node: None,
                    labels: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::CHECKPOINT_EXPORT],
        dispatch(checkpoints::Export { target: snapshot() }, &mut world.core),
    );
    cases.hidden(
        &[route::CHECKPOINT_REMOVE],
        dispatch(
            checkpoints::Remove {
                target: snapshot(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_checkpoints_read_as_missing() -> Result {
    check(cases)
}
