use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::DURABLE_CLASSES],
        dispatch(durables::ListClasses, &mut world.core),
    )?;
    let class_request = || ClassRequest {
        request_id: RequestId::new(),
        spec: world.class_spec.clone(),
    };
    cases.hidden(
        &[route::DURABLE_CLASSES],
        dispatch(
            durables::CreateClass {
                request: class_request(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS],
        dispatch(
            durables::GetClass {
                target: "chat".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS_UPDATE],
        dispatch(
            durables::UpdateClass {
                target: "chat".into(),
                request: class_request(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS_REMOVE],
        dispatch(
            durables::RemoveClass {
                target: "chat".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::DURABLE_CLASS_SHARDS],
        dispatch(
            durables::Shards {
                target: "chat".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::DURABLES],
        dispatch(
            durables::List {
                class: "chat".into(),
            },
            &mut world.core,
        ),
    );
    let sandbox = || ("chat".to_owned(), "room-1".to_owned());
    cases.hidden(&[route::DURABLE], {
        let (class, key) = sandbox();
        dispatch(durables::Get { class, key }, &mut world.core)
    });
    cases.hidden(&[route::DURABLE_ACTIVATE], {
        let (class, key) = sandbox();
        dispatch(durables::Activate { class, key }, &mut world.core)
    });
    cases.hidden(&[route::DURABLE_RESTART], {
        let (class, key) = sandbox();
        dispatch(durables::Restart { class, key }, &mut world.core)
    });
    cases.hidden(&[route::DURABLE_REMOVE], {
        let (class, key) = sandbox();
        dispatch(durables::Remove { class, key }, &mut world.core)
    });
    // A fetch finds the class first, then a script class's shard owner.
    cases.hidden(
        &[route::DURABLE_FETCH],
        dispatch(
            durables::GetClass {
                target: "chat".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(&[], {
        let (class, key) = sandbox();
        dispatch(durables::ScriptOwner { class, key }, &mut world.core)
    });
    Ok(())
}

#[test]
fn test_another_projects_durable_sandboxes_read_as_missing() -> Result {
    check(cases)
}
