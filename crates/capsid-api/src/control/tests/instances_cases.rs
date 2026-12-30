use std::collections::BTreeSet;

use capsid_core::units::MINUTE_MS;
use capsid_model::{
    LinkId, Valid,
    change::{Change, ChangeRequest, Delay},
    edge::links::{CreateLink, LinkKind},
    files::{CreateFileLink, Direction},
    standby::Standby,
};

use super::*;
use crate::{
    control::{edge, file_links},
    pages::InstanceQuery,
};

pub(crate) fn cases(world: &mut World, cases: &mut Coverage) -> Result {
    cases.empty(
        &[route::INSTANCES],
        dispatch(
            instances::List {
                query: InstanceQuery::default(),
            },
            &mut world.core,
        )
        .map(|page| page.records),
    )?;
    cases.empty(
        &[route::PENDING],
        dispatch(instances::ListPending, &mut world.core),
    )?;
    cases.empty(
        &[route::TOP],
        dispatch(top::Get, &mut world.core).map(|top| top.groups),
    )?;
    cases.refused(
        &[route::INSTANCES],
        dispatch(
            instances::Create {
                request: CreateRequest {
                    request_id: world.creation_request,
                    spec: spec("app"),
                },
            },
            &mut world.core,
        ),
    );
    let target = || world.instance.id.to_string();
    cases.hidden(
        &[route::INSTANCE],
        dispatch(instances::Get { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::INSTANCE],
        dispatch(
            instances::Get {
                target: "app".into(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::OPERATION],
        dispatch(
            instances::GetOperation {
                id: world.created.operation.id,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::RUN],
        dispatch(
            instances::RunStatus {
                request_id: world.creation_request,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::RUN_CANCEL],
        dispatch(
            instances::CancelRun {
                request_id: world.creation_request,
            },
            &mut world.core,
        ),
    );
    cases.refused(
        &[route::RUNS],
        dispatch(
            instances::Run {
                request: RunRequest {
                    request_id: world.creation_request,
                    run: RunSpec {
                        name: valid_name("app"),
                        auto_remove: false,
                        sleep_after_ms: None,
                        standby: Standby::None,
                        standby_every_ms: None,
                        launch: Launch::new("local".to_owned()),
                    },
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_STOP],
        dispatch(
            instances::Stop {
                target: target(),
                request: instance_request(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_SET],
        dispatch(
            instances::Set {
                target: target(),
                request: ChangeRequest {
                    request_id: RequestId::new(),
                    change: Change {
                        lifetime: Some(Delay::Never),
                        ..Change::default()
                    },
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_REMOVE],
        dispatch(
            instances::Remove {
                target: target(),
                request: RemoveRequest {
                    request_id: RequestId::new(),
                    expected_attempt: None,
                    force: true,
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_START],
        dispatch(
            instances::Start {
                target: target(),
                request: instance_request(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_SLEEP],
        dispatch(
            instances::Sleep {
                target: target(),
                request: instance_request(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_WAKE],
        dispatch(instances::Wake { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::INSTANCE_LINKS],
        dispatch(
            edge::CreateLink {
                caller: world.caller.clone(),
                target: target(),
                create: Valid::create(CreateLink {
                    kind: LinkKind::View,
                    ttl_ms: MINUTE_MS,
                    embed: BTreeSet::new(),
                })?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_LINKS],
        dispatch(edge::ListLinks { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::INSTANCE_LINK_REMOVE],
        dispatch(
            edge::RemoveLink {
                target: target(),
                id: LinkId::new(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_ATTEMPTS],
        dispatch(
            instances::ListAttempts { target: target() },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_CREDENTIALS],
        dispatch(
            issuers::InstanceCredentials { target: target() },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_ATTEMPT],
        dispatch(
            instances::GetAttempt {
                target: target(),
                attempt: world.instance.attempt,
            },
            &mut world.core,
        ),
    );
    for (routes, purpose) in [
        (
            &[
                route::INSTANCE_EXEC,
                route::INSTANCE_EXEC_OUTPUT,
                route::INSTANCE_EXEC_ATTACH,
                route::INSTANCE_EXEC_SIGNAL,
            ][..],
            Purpose::Command,
        ),
        (
            &[route::INSTANCE_LOGS][..],
            Purpose::Logs {
                offset: 0,
                stream: LogStream::Application,
            },
        ),
        (&[route::INSTANCE_RESULT][..], Purpose::Result),
        (&[route::INSTANCE_FS][..], Purpose::Files),
    ] {
        cases.hidden(
            routes,
            dispatch(
                instances::Select {
                    target: target(),
                    attempt: None,
                    purpose,
                },
                &mut world.core,
            ),
        );
    }
    cases.hidden(
        &[route::INSTANCE_EXEC],
        dispatch(
            bundles::Check {
                mounts: vec![Mount {
                    bundle: world.bundle.id.clone(),
                    target: "/app".into(),
                }],
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_FILE_LINKS],
        dispatch(
            file_links::Create {
                caller: world.caller.clone(),
                target: target(),
                create: Valid::create(CreateFileLink {
                    direction: Direction::Download,
                    path: "/etc/hostname".into(),
                })?,
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_FILES],
        dispatch(
            instances::CopyEndpoint {
                target: target(),
                request: CopyRequest {
                    expected_attempt: None,
                    request_id: RequestId::new(),
                    action: copy::Action::Download {
                        path: b"/etc/hostname".to_vec(),
                    },
                },
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_COMMIT, route::INSTANCE_COMMIT_STEP],
        dispatch(
            commits::Source {
                caller: world.caller.clone(),
                target: target(),
            },
            &mut world.core,
        ),
    );
    cases.hidden(
        &[route::INSTANCE_TCP],
        dispatch(instances::TcpAttach { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::INSTANCE_EGRESS],
        dispatch(egress::Status { target: target() }, &mut world.core),
    );
    cases.hidden(
        &[route::INSTANCE_MOVE],
        dispatch(
            relocations::Move {
                target: target(),
                request: moving(),
            },
            &mut world.core,
        ),
    );
    Ok(())
}
