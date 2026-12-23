use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let target = || world.instance.id.to_string();
    cases.empty(
        &[route::CHECKPOINTS],
        dispatch(checkpoints::List { after: None }, &mut world.core).map(|page| page.records),
    )?;
    cases.hidden(
        &[route::CHECKPOINTS],
        dispatch(
            checkpoints::Create {
                request: checkpoint::CreateRequest {
                    request_id: RequestId::new(),
                    instance: target(),
                    name: None,
                    keep_running: false,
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
                    names: vec![valid_name("fork")],
                    placement: None,
                    network: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::CHECKPOINT_SHARE],
        dispatch(
            checkpoints::Share {
                target: snapshot(),
                request: checkpoint::ShareRequest { shared: true },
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
