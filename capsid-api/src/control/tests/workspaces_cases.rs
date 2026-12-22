use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    let target = || world.instance.id.to_string();
    cases.empty(
        &[route::WORKSPACES],
        dispatch(workspaces::List, &mut world.core),
    )?;
    cases.hidden(
        &[route::WORKSPACES],
        dispatch(
            workspaces::Create {
                request: Valid::create(workspace::CreateRequest {
                    request_id: RequestId::new(),
                    name: valid_name("copy"),
                    storage: world.storage.id.to_string(),
                    quota: Quota {
                        bytes: 64 * 1024,
                        inodes: 32,
                    },
                })?,
            },
            &mut world.core,
        ),
    );
    let files = || world.workspace.id.to_string();
    cases.hidden(
        &[route::WORKSPACE],
        dispatch(workspaces::Get { target: files() }, &mut world.core),
    );
    cases.hidden(
        &[route::WORKSPACE_ATTACH],
        dispatch(
            workspaces::Attach {
                target: files(),
                request: Valid::create(AttachRequest {
                    request_id: RequestId::new(),
                    instance: target(),
                    expected_attempt: world.instance.attempt,
                    target: "/workspaces/other".into(),
                    access: Access::ReadOnly,
                })?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKSPACE_ATTACHMENT],
        dispatch(
            workspaces::GetAttachment {
                id: world.attachment.id,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKSPACE_DETACH],
        dispatch(
            workspaces::Detach {
                id: world.attachment.id,
                request: DetachRequest {
                    request_id: RequestId::new(),
                    mode: DetachMode::Revoke,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::WORKSPACE_REMOVE],
        dispatch(
            workspaces::Remove {
                target: files(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_workspaces_read_as_missing() -> Result {
    check(cases)
}
