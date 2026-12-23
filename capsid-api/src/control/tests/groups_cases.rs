use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::JOB_GROUPS],
        dispatch(groups::List { after: None }, &mut world.core).map(|page| page.records),
    )?;
    cases.refused(
        &[route::JOB_GROUPS],
        dispatch(
            groups::Create {
                request: group::CreateRequest {
                    request_id: world.group_request,
                    spec: world.group_spec.clone(),
                },
            },
            &mut world.core,
        ),
    );
    let batch = || world.group.id.to_string();
    cases.hidden(
        &[route::JOB_GROUP],
        dispatch(groups::Get { target: batch() }, &mut world.core),
    );
    cases.hidden(
        &[route::JOB_GROUP_SUBMIT],
        dispatch(
            groups::Submit {
                target: batch(),
                request: group::SubmitRequest {
                    request_id: RequestId::new(),
                    spec: serde_json::from_value(json!({
                        "name":"batch-1","kind":"job","image":"local","egress":"none"
                    }))?,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::JOB_GROUP_CANCEL],
        dispatch(
            groups::Cancel {
                target: batch(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::JOB_GROUP_REMOVE],
        dispatch(
            groups::Remove {
                target: batch(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_job_groups_read_as_missing() -> Result {
    check(cases)
}
