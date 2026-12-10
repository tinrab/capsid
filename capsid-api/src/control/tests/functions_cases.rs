use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let target = || "square".to_owned();
    cases.empty(
        &[route::FUNCTIONS],
        dispatch(functions::List, &mut world.core),
    )?;
    cases.hidden(
        &[route::FUNCTIONS],
        dispatch(
            functions::Deploy {
                request: function::DeployRequest {
                    spec: world.function_spec.clone(),
                    lease_ms: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::FUNCTION],
        dispatch(functions::Get { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::FUNCTION_RENEW],
        dispatch(functions::Renew { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::FUNCTION_REMOVE],
        dispatch(functions::Remove { target: target() }, &mut world.core),
    );
    for target in [target(), world.call.function.to_string()] {
        cases.hidden(
            &[route::FUNCTION_CALLS],
            dispatch(
                functions::Submit {
                    target: target.clone(),
                    request: function::SubmitRequest {
                        calls: vec![function::NewCall {
                            id: CallId::new(),
                            input: function::Payload {
                                format: function::Format::Json,
                                data: b"{}".to_vec(),
                            },
                        }],
                        keep_ms: None,
                    },
                },
                &mut world.core,
            ),
        );
        cases.hidden(
            &[route::FUNCTION_ANSWERS],
            dispatch(
                functions::Find {
                    target: target.clone(),
                },
                &mut world.core,
            ),
        );
        cases.hidden(
            &[route::FUNCTION_CANCEL],
            dispatch(
                functions::Cancel {
                    target,
                    request: function::CancelRequest {
                        calls: BTreeSet::from([world.call.id]),
                    },
                },
                &mut world.core,
            ),
        );
    }
    cases.hidden(
        &[route::CALL],
        dispatch(
            functions::GetCall {
                call: world.call.id,
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_functions_and_calls_read_as_missing() -> Result {
    check(cases)
}
