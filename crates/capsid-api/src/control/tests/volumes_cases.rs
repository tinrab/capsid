use super::*;

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(&[route::VOLUMES], dispatch(volumes::List, &mut world.core))?;
    cases.refused(
        &[route::VOLUMES],
        dispatch(
            volumes::Create {
                request: serde_json::from_value(json!({
                    "request_id": world.data_request,
                    "spec": volume_spec("data", Filesystem::Ext4),
                }))?,
                owner: None,
            },
            &mut world.core,
        ),
    );
    let volume = || world.data.id.to_string();
    cases.hidden(
        &[route::VOLUME],
        dispatch(volumes::Get { target: volume() }, &mut world.core),
    );
    cases.hidden(
        &[route::VOLUME_REMOVE],
        dispatch(
            volumes::Remove {
                target: volume(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_GROW],
        dispatch(
            volumes::Grow {
                target: volume(),
                request: GrowRequest {
                    request_id: RequestId::new(),
                    size_mib: 64,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_MOVE],
        dispatch(
            volumes::Move {
                target: volume(),
                request: moving(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUPS],
        dispatch(
            volumes::CreateBackup {
                target: volume(),
                request: backup::CreateRequest {
                    request_id: RequestId::new(),
                    name: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUPS],
        dispatch(
            volumes::ListBackups {
                volume: Some(volume()),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_BACKUP_POLICY],
        dispatch(
            volumes::SetPolicy {
                target: volume(),
                request: PolicyRequest { policy: None },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::VOLUME_RESTORE],
        dispatch(
            volumes::Restore {
                target: volume(),
                request: RestoreRequest {
                    request_id: RequestId::new(),
                    backup: world.backup.id.to_string(),
                    node: None,
                    size_mib: None,
                },
            },
            &mut world.core,
        ),
    );
    cases.empty(
        &[route::BACKUPS],
        dispatch(volumes::ListBackups { volume: None }, &mut world.core),
    )?;
    cases.hidden(
        &[route::BACKUP],
        dispatch(
            volumes::GetBackup {
                target: world.backup.id.to_string(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::BACKUP_REMOVE],
        dispatch(
            volumes::RemoveBackup {
                target: world.backup.id.to_string(),
                request: idempotent(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}

#[test]
fn test_another_projects_volumes_and_backups_read_as_missing() -> Result {
    check(cases)
}
