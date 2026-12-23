use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let listed = dispatch(
        projects::List {
            caller: world.caller.clone(),
            selector: Default::default(),
        },
        &mut world.core,
    )?;
    assert_eq!(
        listed.iter().map(|project| project.id).collect::<Vec<_>>(),
        [world.b.id]
    );
    cases.covered.insert(route::PROJECTS);
    cases.hidden(
        &[route::PROJECT],
        dispatch(
            projects::Get {
                caller: world.caller.clone(),
                target: "team-a".into(),
            },
            &mut world.core,
        ),
    );
    let missing = dispatch(
        projects::Get {
            caller: world.caller.clone(),
            target: "team-z".into(),
        },
        &mut world.core,
    )
    .err()
    .ok_or("a missing project was found")?;
    let hidden = dispatch(
        projects::Get {
            caller: world.caller.clone(),
            target: world.a.id.to_string(),
        },
        &mut world.core,
    )
    .err()
    .ok_or("another project was found")?;
    assert_eq!(
        hidden
            .to_string()
            .replace(&world.a.id.to_string(), "team-z"),
        missing.to_string()
    );
    // B's admin changes projects below B only, and names no profile or role
    // that A owns.
    let other = || "team-a".to_owned();
    let owner = || Some("team-a".to_owned());
    cases.hidden(
        &[route::PROJECT_REMOVE],
        dispatch(
            projects::Remove {
                caller: world.caller.clone(),
                target: other(),
                request: project::RemoveRequest {
                    request_id: RequestId::new(),
                    purge: true,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_SUSPEND],
        dispatch(
            projects::Suspend {
                caller: world.caller.clone(),
                target: other(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_RESUME],
        dispatch(
            projects::Resume {
                caller: world.caller.clone(),
                target: other(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROJECT_ROTATE_KEY],
        dispatch(
            projects::RotateKey {
                caller: world.caller.clone(),
                target: other(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROFILES],
        dispatch(
            profiles::List {
                caller: world.caller.clone(),
                owner: owner(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROFILE],
        dispatch(
            profiles::Put {
                caller: world.caller.clone(),
                owner: owner(),
                name: valid_name("plan"),
                update: Default::default(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::PROFILE_REMOVE],
        dispatch(
            profiles::Remove {
                caller: world.caller.clone(),
                owner: owner(),
                name: valid_name("plan"),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::ROLES],
        dispatch(
            access::ListRoles {
                caller: world.caller.clone(),
                owner: owner(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::ROLE],
        dispatch(
            access::GetRole {
                caller: world.caller.clone(),
                owner: owner(),
                name: valid_name("reader"),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::ROLE_REMOVE],
        dispatch(
            access::RemoveRole {
                caller: world.caller.clone(),
                owner: owner(),
                name: valid_name("reader"),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::TOKENS],
        dispatch(
            tokens::Create {
                caller: world.caller.clone(),
                request: CreateTokenRequest {
                    request_id: RequestId::new(),
                    name: valid_name("stolen"),
                    role: Name::built_in(ADMIN),
                    on: Some(ObjectTarget {
                        kind: ObjectKind::Project,
                        name: Some("team-a".into()),
                    }),
                    ttl_ms: 60_000,
                },
            },
            &mut world.core,
        ),
    );
    let listed = dispatch(
        tokens::List {
            caller: world.caller.clone(),
        },
        &mut world.core,
    )?;
    assert!(
        listed.iter().all(|token| token.project == Some(world.b.id)),
        "{listed:?}"
    );
    cases.hidden(
        &[route::TOKEN],
        dispatch(
            tokens::Get {
                caller: world.caller.clone(),
                target: world.token.id.to_string(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::TOKEN_REVOKE],
        dispatch(
            tokens::Revoke {
                caller: world.caller.clone(),
                target: world.token.id.to_string(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_projects_and_tokens_read_as_missing() -> Result {
    check(cases)
}
