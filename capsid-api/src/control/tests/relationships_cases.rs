use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let deploy: SubjectTarget = format!("token/{}", world.token.id).parse()?;
    for object in ["project/team-a", "instance/app", "volume/data"] {
        cases.hidden(
            &[route::ACCESS],
            dispatch(
                access::List {
                    caller: world.caller.clone(),
                    query: AccessQuery {
                        object: Some(object.into()),
                        subject: None,
                    },
                },
                &mut world.core,
            ),
        );
        cases.hidden(
            &[route::ACCESS],
            dispatch(
                access::Grant {
                    caller: world.caller.clone(),
                    request: GrantRequest {
                        request_id: RequestId::new(),
                        role: Name::built_in(MEMBER),
                        object: object.parse()?,
                        subject: deploy.clone(),
                        ttl_ms: None,
                    },
                },
                &mut world.core,
            ),
        );
        cases.hidden(
            &[route::ACCESS_REVOKE],
            dispatch(
                access::Revoke {
                    caller: world.caller.clone(),
                    request: RevokeRequest {
                        role: Name::built_in(MEMBER),
                        object: object.parse()?,
                        subject: deploy.clone(),
                    },
                },
                &mut world.core,
            ),
        );
    }
    let listed = dispatch(
        access::List {
            caller: world.caller.clone(),
            query: AccessQuery::default(),
        },
        &mut world.core,
    )?;
    assert!(
        listed
            .iter()
            .all(|relationship| relationship.project == Some(world.b.id)),
        "{listed:?}"
    );
    Ok(())
}

#[test]
fn test_another_projects_relationships_read_as_missing() -> Result {
    check(cases)
}
