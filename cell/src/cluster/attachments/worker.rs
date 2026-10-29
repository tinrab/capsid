//! Worker-owned attachment execution with no controller database or inbound port.

use super::super::{sessions::Session, transport, worker::load_membership};
use super::{Claim, Failure, Operation, Poll, Ticket, direct::Handshake};
use crate::{domain::DesiredState, host, store::WorkerJournal, supervisor::SupervisorConfig};
use axum::http::Method;
use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, sync::watch, task::JoinSet};

pub(crate) struct Task {
    session: watch::Sender<Option<Session>>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}
impl Task {
    pub(crate) fn start(root: PathBuf, management: crate::worker::ManagementHandle) -> Self {
        let (session, mut current) = watch::channel(None);
        let (stop, mut stopping) = watch::channel(false);
        let task = tokio::spawn(async move {
            let mut channels = JoinSet::new();
            let mut active = std::collections::BTreeMap::new();
            let mut poll_error = None;
            loop {
                while let Some(result) = channels.try_join_next() {
                    if let Ok(id) = result {
                        active.remove(&id);
                    }
                }
                let selected = *current.borrow_and_update();
                if let Some(session) = selected {
                    let polling = async {
                        let member = load_membership(&root)?;
                        transport::request::<Vec<Ticket>>(
                            &member.cluster,
                            Some((&member.certificate.certificate, &member.key)),
                            Method::POST,
                            "/worker/v1/attachments",
                            &Poll { session },
                        )
                        .await
                    };
                    let result = tokio::select! {
                        _=stopping.changed()=>break,
                        _=current.changed()=>{channels.abort_all(); while channels.join_next().await.is_some() {} active.clear(); continue;},
                        result=polling=>result,
                    };
                    if let Err(error) = &result {
                        let message = error.to_string().chars().take(2048).collect::<String>();
                        if poll_error.as_ref() != Some(&message) {
                            eprintln!("worker attachment poll: {message}");
                            poll_error = Some(message);
                        }
                    } else {
                        poll_error = None;
                    }
                    if let Ok(tickets) = result {
                        for ticket in tickets {
                            let data = ticket.operation.is_data();
                            let limit = if data {
                                crate::workspace::data::NODE_LIMIT
                            } else {
                                super::NODE_LIMIT
                            };
                            if active.values().filter(|value| **value == data).count() >= limit {
                                continue;
                            }
                            if active.insert(ticket.id, data).is_some() {
                                continue;
                            }
                            let directory = root.clone();
                            let management = management.clone();
                            channels.spawn(async move {
                                let id = ticket.id;
                                if let Err(error) =
                                    serve(&directory, session, ticket, management).await
                                {
                                    eprintln!("worker attachment {id}: {error}");
                                }
                                id
                            });
                        }
                    }
                }
                tokio::select! {
                    _=stopping.changed()=>break,
                    _=current.changed()=>{channels.abort_all(); while channels.join_next().await.is_some() {} active.clear();},
                    _=tokio::time::sleep(Duration::from_millis(100))=>{},
                }
            }
            channels.abort_all();
            while channels.join_next().await.is_some() {}
        });
        Self {
            session,
            stop,
            task,
        }
    }
    pub(crate) fn direct(
        &self,
        management: crate::worker::ManagementHandle,
    ) -> super::direct::worker::Context {
        super::direct::worker::Context {
            current: self.session.subscribe(),
            management,
        }
    }

    pub(crate) fn update(&self, session: Option<Session>) {
        self.session.send_if_modified(|old| {
            if *old == session {
                false
            } else {
                *old = session;
                true
            }
        });
    }
    pub(crate) async fn shutdown(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
    }
}

pub(super) enum Prepared {
    Tcp(std::os::unix::net::UnixStream),
    Managed {
        request: cell_protocol::copy::Request,
        id: crate::domain::AttemptId,
        staging: PathBuf,
    },
    WorkspaceData(std::os::unix::net::UnixStream),
    Result(Vec<u8>),
    Stream(std::os::unix::net::UnixStream),
}

fn validate_workspace_action(action: &cell_protocol::GuestAction) -> io::Result<()> {
    if !matches!(
        action,
        cell_protocol::GuestAction::Capabilities
            | cell_protocol::GuestAction::WorkspaceMount { .. }
            | cell_protocol::GuestAction::WorkspaceMountStatus { .. }
            | cell_protocol::GuestAction::WorkspaceUnmount { .. }
    ) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace client channel rejects unrelated guest operations",
        ));
    }
    Ok(())
}

pub(super) fn prepare(root: &Path, session: Session, ticket: &Ticket) -> io::Result<Prepared> {
    if let Operation::WorkspaceClient { action, .. } = &ticket.operation {
        validate_workspace_action(action)?;
    }
    let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    if journal.node_id().map_err(io::Error::other)? != ticket.target.node
        || ticket.target.node != session.node
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment belongs to another node",
        ));
    }
    let instance = journal.execution_instance(ticket.target.instance)?;
    if let Operation::ManagedCopy { request_id, action } = &ticket.operation {
        cell_files::validate_copy_action(action)?;
        let intent = journal
            .management_intents()?
            .into_iter()
            .find(|intent| intent.id == ticket.target.attempt)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "management attachment has no accepted grant",
                )
            })?;
        if intent.instance != instance.id
            || intent.request.to_string() != *request_id
            || intent.action_digest != crate::remote_management::action_digest(action)?
            || intent.desired != crate::remote_management::Desired::Open
            || host::unix_millis()? >= intent.expires_ms
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "management attachment differs from its accepted action",
            ));
        }
        return Ok(Prepared::Managed {
            request: cell_protocol::copy::Request {
                version: cell_protocol::copy::VERSION,
                attempt_id: intent.id.to_string(),
                request_id: request_id.clone(),
                action: action.clone(),
            },
            id: intent.id,
            staging: root.join("management").join(intent.id.to_string()),
        });
    }
    if !journal
        .execution_attempts(instance.id)?
        .iter()
        .any(|a| a.id == ticket.target.attempt)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment attempt is not in accepted worker intent",
        ));
    }
    let directory = root
        .join("attempts")
        .join(ticket.target.attempt.to_string());
    if let Operation::Logs { offset, serial } = ticket.operation {
        let name = if serial {
            "serial-log.json"
        } else {
            "application-log.json"
        };
        let log: crate::logs::RetainedLog = host::read_json(&directory.join(name))?;
        log.validate()?;
        let mut bytes = Vec::new();
        cell_protocol::write_frame(&mut bytes, &log.chunk(offset))?;
        return Ok(Prepared::Result(bytes));
    }
    if instance.attempt != ticket.target.attempt || instance.desired != DesiredState::Running {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment attempt is no longer current and running",
        ));
    }
    let snapshot: crate::supervisor::Snapshot = host::read_json(&directory.join("status.json"))?;
    if snapshot.attempt != ticket.target.attempt
        || snapshot.host_boot_id != host::boot_id()?
        || !host::process_is_live(&snapshot.supervisor)?
    {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "attachment VM supervisor is not live",
        ));
    }
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    let socket = crate::supervisor::vm_root(root, &config).join("vsock.sock");
    match &ticket.operation {
        Operation::WorkspaceClient { request_id, action } => {
            let (socket, _) = crate::workspace::storage::execution_endpoint(root, &instance)?;
            let result =
                host::guest_request(&socket, ticket.target.attempt, request_id, action.clone())?;
            let mut bytes = Vec::new();
            cell_protocol::write_frame(&mut bytes, &result)?;
            Ok(Prepared::Result(bytes))
        }
        Operation::WorkspaceData {
            attachment,
            id,
            grant,
        } => {
            if grant.storage_attempt != ticket.target.attempt.to_string()
                || grant.attachment != attachment.to_string()
                || grant.id != id.to_string()
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "workspace data ticket changed authority",
                ));
            }
            let socket = crate::workspace::storage::endpoint(root, &instance)?;
            Ok(Prepared::WorkspaceData(crate::workspace::data::admit(
                &socket, grant,
            )?))
        }
        Operation::WorkspaceStorage { request } => {
            if request.storage_attempt != ticket.target.attempt.to_string() {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "workspace RPC differs from the authorized storage execution",
                ));
            }
            let socket = crate::workspace::storage::endpoint(root, &instance)?;
            let response = crate::workspace::storage::exchange(&socket, request)?;
            let mut bytes = Vec::new();
            cell_protocol::write_frame(&mut bytes, &response)?;
            Ok(Prepared::Result(bytes))
        }
        Operation::Tcp { port } => {
            use cell_protocol::forwarding;
            if !instance
                .spec
                .published_ports
                .iter()
                .any(|declared| declared.guest_port == *port)
                || !matches!(snapshot.observed, crate::domain::ObservedState::Running { application_ready, .. }
                    if application_ready || instance.spec.process.readiness.is_none())
                || config.instance != instance.id
                || config.attempt != ticket.target.attempt
                || config.spec != instance.spec
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "TCP attachment requires the current ready attempt and declared port",
                ));
            }
            let mut wire =
                host::connect_vsock(&socket, forwarding::PORT, forwarding::CONNECT_TIMEOUT)?;
            cell_protocol::write_frame(
                &mut wire,
                &forwarding::Request {
                    version: forwarding::VERSION,
                    attempt: ticket.target.attempt.to_string(),
                    port: *port,
                },
            )?;
            let response: forwarding::Response = cell_protocol::read_frame(&mut wire)?;
            if !response.accepted
                || response.version != forwarding::VERSION
                || response.attempt != ticket.target.attempt.to_string()
            {
                return Err(io::Error::other("guest rejected declared TCP attachment"));
            }
            let socket: std::os::unix::net::UnixStream = wire.into_socket().into();
            socket.set_read_timeout(None)?;
            socket.set_write_timeout(None)?;
            socket.set_nonblocking(true)?;
            Ok(Prepared::Tcp(socket))
        }
        Operation::ManagedCopy { .. } => Err(io::Error::other(
            "management attachment reached application execution",
        )),
        Operation::Copy { request_id, action } => {
            cell_files::validate_copy_action(action)?;
            if matches!(action, cell_protocol::copy::Action::Upload { .. }) {
                let boot: serde_json::Value = host::read_json(
                    &crate::supervisor::vm_root(root, &config).join("config.json"),
                )?;
                if !boot
                    .get("drives")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|drives| {
                        drives.iter().any(|drive| {
                            drive.get("drive_id").and_then(serde_json::Value::as_str)
                                == Some("private")
                                && drive.get("cache_type").and_then(serde_json::Value::as_str)
                                    == Some("Writeback")
                        })
                    })
                {
                    return Err(io::Error::other(
                        "this running instance uses a legacy disk cache mode; create a new instance with current host binaries before remote upload",
                    ));
                }
            }
            let mut wire =
                host::connect_vsock(&socket, cell_protocol::copy::PORT, Duration::from_secs(2))?;
            cell_protocol::write_frame(
                &mut wire,
                &cell_protocol::copy::Request {
                    version: cell_protocol::copy::VERSION,
                    attempt_id: ticket.target.attempt.to_string(),
                    request_id: request_id.clone(),
                    action: action.clone(),
                },
            )?;
            let socket: std::os::unix::net::UnixStream = wire.into_socket().into();
            socket.set_read_timeout(None)?;
            socket.set_write_timeout(None)?;
            socket.set_nonblocking(true)?;
            Ok(Prepared::Stream(socket))
        }
        Operation::Control { request_id, action } => {
            if !matches!(
                action,
                cell_protocol::GuestAction::Exec { .. }
                    | cell_protocol::GuestAction::ExecSession { .. }
                    | cell_protocol::GuestAction::ExecStatus { .. }
            ) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "guest action is not an authorized attachment operation",
                ));
            }
            let result =
                host::guest_request(&socket, ticket.target.attempt, request_id, action.clone())?;
            let mut bytes = Vec::new();
            cell_protocol::write_frame(&mut bytes, &result)?;
            Ok(Prepared::Result(bytes))
        }
        Operation::Attach { exec_id, offset } => {
            let mut wire = host::connect_vsock(
                &socket,
                cell_protocol::session::PORT,
                Duration::from_secs(2),
            )?;
            cell_protocol::write_frame(
                &mut wire,
                &cell_protocol::session::Attach {
                    version: cell_protocol::session::VERSION,
                    attempt_id: ticket.target.attempt.to_string(),
                    exec_id: exec_id.clone(),
                    offset: *offset,
                },
            )?;
            // The controller consumes the guest's first event before upgrading the public API.
            let socket: std::os::unix::net::UnixStream = wire.into_socket().into();
            socket.set_nonblocking(true)?;
            socket.set_read_timeout(None)?;
            socket.set_write_timeout(None)?;
            Ok(Prepared::Stream(socket))
        }
        Operation::Logs { .. } => unreachable!(),
    }
}

async fn serve(
    root: &Path,
    session: Session,
    ticket: Ticket,
    management: crate::worker::ManagementHandle,
) -> io::Result<()> {
    // Claim transport capacity before any guest side effect. A ticket that cannot
    // obtain a stream expires unclaimed, so the controller knows it never started.
    let member = load_membership(root)?;
    let channel = transport::attachment_connect(
        &member.cluster,
        (&member.certificate.certificate, &member.key),
        &Claim {
            session,
            ticket: ticket.id,
        },
    )
    .await?;
    answer(root, session, ticket, channel, management).await
}

/// The one post-claim step shared by brokered and direct attachments: prepare the guest
/// side, report the outcome in a single handshake frame, then transfer.
pub(super) async fn answer<
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
>(
    root: &Path,
    session: Session,
    ticket: Ticket,
    mut channel: T,
    management: crate::worker::ManagementHandle,
) -> io::Result<()> {
    let directory = root.to_owned();
    let prepared = tokio::task::spawn_blocking(move || prepare(&directory, session, &ticket))
        .await
        .map_err(io::Error::other)?;
    let failure = prepared.as_ref().err().map(|error| Failure {
        busy: error.kind() == io::ErrorKind::AlreadyExists,
        message: error.to_string().chars().take(2048).collect(),
    });
    super::direct::write(&mut channel, &Handshake { failure })
        .await
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!("sending attachment handshake: {error}"),
            )
        })?;
    match prepared {
        Ok(prepared) => transfer(root, prepared, channel, management).await,
        Err(error) => {
            // Dropping a peer tunnel can discard its buffered final frame.
            let _ = tokio::time::timeout(Duration::from_secs(2), channel.shutdown()).await;
            Err(error)
        }
    }
}

async fn transfer<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    root: &Path,
    prepared: Prepared,
    mut channel: T,
    management: crate::worker::ManagementHandle,
) -> io::Result<()> {
    match prepared {
        Prepared::WorkspaceData(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            crate::workspace::data::relay(&mut channel, &mut guest).await?;
        }
        Prepared::Tcp(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            super::tcp::relay(&mut channel, &mut guest).await?;
        }
        Prepared::Managed {
            request,
            id,
            staging,
        } => {
            let cancel = tokio_util::sync::CancellationToken::new();
            let _cancel_on_drop = cancel.clone().drop_guard();
            let root = root.to_owned();
            tokio::task::spawn_blocking(move || {
                let owner = match wait_management_image(&root, id, &cancel)
                    .and_then(|()| management.acquire(id, request.clone(), cancel.clone()))
                {
                    Ok(owner) => owner,
                    Err(error) => {
                        let mut response = Vec::new();
                        cell_protocol::write_frame(
                            &mut response,
                            &cell_protocol::copy::Response::Rejected {
                                message: error.to_string().chars().take(512).collect(),
                            },
                        )?;
                        tokio::runtime::Handle::current().block_on(async {
                            channel.write_all(&response).await?;
                            channel.shutdown().await
                        })?;
                        return Ok(());
                    }
                };
                // Claim the transport before bootstrap; the public client may stage input
                // while the bounded helper is starting.
                let mut prefix = Vec::new();
                cell_protocol::write_frame(&mut prefix, &cell_protocol::copy::Response::Ready)?;
                let handle = tokio::runtime::Handle::current();
                handle.block_on(channel.write_all(&prefix))?;
                let result = crate::management::transfer::run(
                    &mut channel,
                    staging,
                    request,
                    &owner,
                    cancel,
                );
                let closed = handle
                    .block_on(tokio::time::timeout(
                        Duration::from_secs(2),
                        channel.shutdown(),
                    ))
                    .map_err(io::Error::other)?;
                result?;
                closed
            })
            .await
            .map_err(io::Error::other)??;
        }
        Prepared::Result(bytes) => {
            channel.write_all(&bytes).await?;
            channel.shutdown().await?;
        }
        Prepared::Stream(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            tokio::io::copy_bidirectional_with_sizes(&mut channel, &mut guest, 8192, 8192).await?;
        }
    }
    Ok(())
}

fn wait_management_image(
    root: &Path,
    id: crate::domain::AttemptId,
    cancel: &tokio_util::sync::CancellationToken,
) -> io::Result<()> {
    let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
    loop {
        if cancel.is_cancelled() {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let intent = journal
            .management_intents()?
            .into_iter()
            .find(|intent| intent.id == id)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "management grant was retired before image installation",
                )
            })?;
        if intent.desired != crate::remote_management::Desired::Open
            || host::unix_millis()? >= intent.expires_ms
            || journal
                .management_observations(intent.instance)?
                .iter()
                .any(|observation| observation.id == id && observation.state.terminated())
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "management grant closed before image installation",
            ));
        }
        if intent.runtime_image.as_ref().is_none_or(|image| {
            root.join("images")
                .join(image)
                .join("prepared.json")
                .is_file()
        }) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[cfg(test)]
mod workspace_tests {
    use super::*;

    #[test]
    fn test_workspace_channel_cannot_execute_or_stop_an_application() {
        for action in [
            cell_protocol::GuestAction::Exec {
                argv: vec!["/bin/sh".into()],
                overrides: Default::default(),
            },
            cell_protocol::GuestAction::Stop { grace_ms: 0 },
            cell_protocol::GuestAction::ManageFiles { user: "0".into() },
        ] {
            assert!(
                matches!(validate_workspace_action(&action), Err(error) if error.kind() == io::ErrorKind::PermissionDenied)
            );
        }
        assert!(validate_workspace_action(&cell_protocol::GuestAction::Capabilities).is_ok());
    }
}
