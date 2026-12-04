use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroU16,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    thread,
    time::Duration,
};

use capsid_host::{
    IgnoreNotFound, StateLayout, diagnostic,
    net::{self, write_frame},
};
use capsid_model::{
    AttemptId, Category, DesiredState, Instance, ObservedState, RequestId,
    cluster::{Role, WorkerSession},
    logs::RetainedLog,
    management::{self as remote, Desired},
    time::UnixMillis,
};
use capsid_protocol::{ErrorReport, GuestResult, copy, forwarding, reason};
use capsid_store::WorkerJournal;
use capsid_vmm::{Channel, DeadlineStream};
use serde::Serialize;
use tokio::{io::AsyncWriteExt, task::JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use capsid_attachment::{AttachmentPoll, Failure, direct::{self, Handshake}};
use capsid_attachment::{self as attachment, Operation, Ticket, workspace::NODE_LIMIT};
use crate::cluster::{polling::{SessionPoller, SessionWork}, transport, enrolled::ManagementHandle};
use capsid_workspace_host::{data, storage};
use capsid_worker::management::transfer;
use capsid_membership::load_membership;
use capsid_cluster_protocol::{Claim, Route};
use capsid_attempt::{Snapshot, SupervisorConfig};
use capsid_error::{Error, Result};

const POLL_INTERVAL: Duration = Duration::from_millis(100);

const IMAGE_INTERVAL: Duration = Duration::from_millis(100);

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

const GUEST_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct Attachments {
    poller: SessionPoller<WorkerSession>,
}

impl Attachments {
    pub(crate) fn start(root: PathBuf, management: ManagementHandle) -> Self {
        let work = Tickets {
            root,
            management,
            channels: JoinSet::new(),
            active: BTreeMap::new(),
            poll_error: None,
        };
        Self {
            poller: SessionPoller::start("worker attachment poll", POLL_INTERVAL, work),
        }
    }

    pub(crate) fn direct(&self, management: ManagementHandle) -> crate::cluster::attachments::direct_worker::Context {
        crate::cluster::attachments::direct_worker::Context {
            current: self.poller.subscribe(),
            management,
        }
    }

    pub(crate) fn update(&self, session: Option<WorkerSession>) {
        self.poller.update(session);
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.poller.shutdown().await
    }
}

struct Tickets {
    root: PathBuf,
    management: ManagementHandle,
    channels: JoinSet<Uuid>,
    // Ticket identifiers in flight, mapped to whether each one moves data.
    active: BTreeMap<Uuid, bool>,
    poll_error: Option<String>,
}

impl Tickets {
    fn report(&mut self, result: &Result<Vec<Ticket>>) {
        let Err(error) = result else {
            self.poll_error = None;
            return;
        };
        let message = reason::of(error);
        if self.poll_error.as_ref() != Some(&message) {
            diagnostic::error!("worker attachment poll: {message}");
            self.poll_error = Some(message);
        }
    }

    fn serve(&mut self, session: WorkerSession, ticket: Ticket) {
        let data = ticket.operation.is_data();
        let limit = if data {
            NODE_LIMIT
        } else {
            attachment::MAX_STREAMS_PER_NODE
        };
        if self.active.values().filter(|value| **value == data).count() >= limit
            || self.active.insert(ticket.id, data).is_some()
        {
            return;
        }

        let root = self.root.clone();
        let management = self.management.clone();
        self.channels.spawn(async move {
            let id = ticket.id;
            if let Err(error) = serve(&root, session, ticket, management).await {
                diagnostic::error!("worker attachment {id}: {}", error.report());
            }
            id
        });
    }
}

impl SessionWork<WorkerSession> for Tickets {
    async fn poll(&mut self, session: WorkerSession) {
        while let Some(result) = self.channels.try_join_next() {
            if let Ok(id) = result {
                self.active.remove(&id);
            }
        }

        let result = async {
            let member = load_membership(&self.root, Role::Worker)?;
            capsid_cluster_protocol::request::<Vec<Ticket>>(
                &self.root,
                &member.cluster,
                Some(member.credentials()),
                Route::Attachments,
                &AttachmentPoll { session },
            )
            .await
        }
        .await;
        self.report(&result);
        for ticket in result.into_iter().flatten() {
            self.serve(session, ticket);
        }
    }

    async fn reset(&mut self) {
        self.channels.shutdown().await;
        self.active.clear();
    }
}

pub(crate) enum Prepared {
    Tcp(UnixStream),
    Managed {
        request: copy::Request,
        id: AttemptId,
        staging: PathBuf,
    },
    WorkspaceData(UnixStream),
    Result(Vec<u8>),
    Stream(UnixStream),
}

fn validate_workspace_action(action: &capsid_protocol::GuestAction) -> Result<()> {
    if !matches!(
        action,
        capsid_protocol::GuestAction::Capabilities
            | capsid_protocol::GuestAction::WorkspaceMount { .. }
            | capsid_protocol::GuestAction::WorkspaceMountStatus { .. }
            | capsid_protocol::GuestAction::WorkspaceUnmount { .. }
    ) {
        return Err(Error::denied(
            "workspace client channel rejects unrelated guest operations",
        ));
    }
    Ok(())
}

pub(crate) fn prepare(root: &Path, session: WorkerSession, ticket: &Ticket) -> Result<Prepared> {
    if let Operation::WorkspaceClient { action, .. } = &ticket.operation {
        validate_workspace_action(action)?;
    }

    let journal = WorkerJournal::open(&root.worker_db())?;
    if journal.node_id()? != ticket.target.node || ticket.target.node != session.node {
        return Err(Error::denied("attachment belongs to another node"));
    }

    let instance = journal.find_execution_instance(ticket.target.instance)?;
    if let Operation::ManagedCopy { request_id, action } = &ticket.operation {
        return prepare_managed(root, &journal, &instance, ticket, *request_id, action);
    }

    if !journal
        .list_execution_attempts(instance.id)?
        .iter()
        .any(|a| a.id == ticket.target.attempt)
    {
        return Err(Error::denied(
            "attachment attempt is not in accepted worker intent",
        ));
    }

    let directory = root.attempt(ticket.target.attempt);
    if let Operation::Logs { offset, stream } = ticket.operation {
        // An attempt that has not started its application has no output yet.
        let log =
            capsid_host::read_json_optional::<RetainedLog>(&directory.join(stream.file_name()))?
                .unwrap_or_default();
        log.validate()?;
        return framed(&log.chunk(offset));
    }

    if let Operation::Result { offset } = ticket.operation {
        return framed(&match fs::read(directory.result()).ignore_not_found()? {
            Some(result) => GuestResult::result_chunk(&result, offset),
            None => GuestResult::NoResult,
        });
    }

    if instance.attempt != ticket.target.attempt || instance.desired != DesiredState::Running {
        return Err(Error::denied(
            "attachment attempt is no longer current and running",
        ));
    }

    let snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
    if snapshot.attempt != ticket.target.attempt
        || snapshot.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::process_is_live(&snapshot.supervisor)?
    {
        return Err(Error::busy("attachment VM supervisor is not live"));
    }

    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
    let running = Running {
        root,
        ticket,
        instance: &instance,
        snapshot: &snapshot,
        config: &config,
        socket: Channel::of(root, &config.launch()),
    };
    running.prepare()
}

fn prepare_managed(
    root: &Path,
    journal: &WorkerJournal,
    instance: &Instance,
    ticket: &Ticket,
    request_id: RequestId,
    action: &copy::Action,
) -> Result<Prepared> {
    action.validate()?;
    let intent = journal
        .list_management_intents()?
        .into_iter()
        .find(|intent| intent.id == ticket.target.attempt)
        .ok_or_else(|| Error::denied("management attachment has no accepted grant"))?;
    if intent.instance != instance.id
        || intent.request != request_id
        || intent.action_digest != remote::action_digest(action)?
        || intent.desired != Desired::Open
        || UnixMillis::now().reached(intent.expires_ms)
    {
        return Err(Error::denied(
            "management attachment differs from its accepted action",
        ));
    }
    Ok(Prepared::Managed {
        request: copy::Request {
            version: capsid_protocol::VERSION,
            attempt_id: intent.id,
            request_id,
            action: action.clone(),
        },
        id: intent.id,
        staging: root.join("management").join(intent.id.to_string()),
    })
}

struct Running<'a> {
    root: &'a Path,
    ticket: &'a Ticket,
    instance: &'a Instance,
    snapshot: &'a Snapshot,
    config: &'a SupervisorConfig,
    socket: Channel,
}

impl Running<'_> {
    fn prepare(&self) -> Result<Prepared> {
        let attempt = self.ticket.target.attempt;
        match &self.ticket.operation {
            Operation::WorkspaceClient { request_id, action } => {
                let (channel, _) = storage::execution_endpoint(self.root, self.instance)?;
                framed(&channel.request(attempt, request_id, action.clone())?)
            }
            Operation::WorkspaceData {
                attachment,
                id,
                grant,
            } => {
                if grant.storage_attempt != attempt
                    || grant.attachment != *attachment
                    || grant.id != *id
                {
                    return Err(Error::denied("workspace data ticket changed authority"));
                }

                let channel = storage::endpoint(self.root, self.instance)?;
                Ok(Prepared::WorkspaceData(data::admit(&channel, grant)?))
            }
            Operation::WorkspaceStorage { request } => {
                if request.storage_attempt != attempt {
                    return Err(Error::denied(
                        "workspace RPC differs from the authorized storage execution",
                    ));
                }

                let channel = storage::endpoint(self.root, self.instance)?;
                framed(&storage::exchange(&channel, request)?)
            }
            Operation::Tcp { port } => self.tcp(*port),
            Operation::Copy { request_id, action } => {
                action.validate()?;
                let mut wire = self
                    .socket
                    .connect(capsid_protocol::ports::COPY, GUEST_CONNECT_TIMEOUT)?;
                capsid_protocol::write_frame(
                    &mut wire,
                    &copy::Request {
                        version: capsid_protocol::VERSION,
                        attempt_id: attempt,
                        request_id: *request_id,
                        action: action.clone(),
                    },
                )?;
                Ok(Prepared::Stream(detach(wire)?))
            }
            Operation::Control { request_id, action } => {
                if !matches!(
                    action,
                    capsid_protocol::GuestAction::Exec { .. }
                        | capsid_protocol::GuestAction::ExecSession { .. }
                        | capsid_protocol::GuestAction::ExecStatus { .. }
                ) {
                    return Err(Error::denied(
                        "guest action is not an authorized attachment operation",
                    ));
                }

                framed(&self.socket.request(attempt, request_id, action.clone())?)
            }
            Operation::Attach { exec_id, offset } => {
                let mut wire = self
                    .socket
                    .connect(capsid_protocol::ports::SESSION, GUEST_CONNECT_TIMEOUT)?;
                capsid_protocol::write_frame(
                    &mut wire,
                    &capsid_protocol::session::Attach {
                        version: capsid_protocol::VERSION,
                        attempt_id: attempt,
                        exec_id: exec_id.clone(),
                        offset: *offset,
                    },
                )?;
                // The controller consumes the guest's first event before upgrading the public API.
                Ok(Prepared::Stream(detach(wire)?))
            }
            Operation::ManagedCopy { .. } | Operation::Logs { .. } | Operation::Result { .. } => {
                Err(Error::internal(
                    "attachment operation reached application execution",
                ))
            }
        }
    }

    fn tcp(&self, port: NonZeroU16) -> Result<Prepared> {
        let attempt = self.ticket.target.attempt;
        let instance = self.instance;
        if !instance
            .spec
            .published_ports
            .iter()
            .any(|declared| declared.guest_port == port)
            || !matches!(self.snapshot.observed, ObservedState::Running { application_ready, .. }
                if application_ready || instance.spec.process.readiness.is_none())
            || self.config.instance != instance.id
            || self.config.attempt != attempt
            || self.config.spec != instance.spec
        {
            return Err(Error::denied(
                "TCP attachment requires the current ready attempt and declared port",
            ));
        }

        let mut wire = self.socket.connect(
            capsid_protocol::ports::FORWARDING,
            forwarding::CONNECT_TIMEOUT,
        )?;
        capsid_protocol::write_frame(&mut wire, &forwarding::Request::new(attempt, port))?;
        let response: forwarding::Response = capsid_protocol::read_frame(&mut wire)?;
        response.verify(attempt)?;
        Ok(Prepared::Tcp(detach(wire)?))
    }
}

fn framed(value: &impl Serialize) -> Result<Prepared> {
    Ok(Prepared::Result(capsid_protocol::encode_frame(value)?))
}

fn detach(wire: DeadlineStream) -> Result<UnixStream> {
    let socket: UnixStream = wire.into_socket().into();
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    socket.set_nonblocking(true)?;
    Ok(socket)
}

async fn serve(
    root: &Path,
    session: WorkerSession,
    ticket: Ticket,
    management: ManagementHandle,
) -> Result<()> {
    // Claim transport capacity before any guest side effect. A ticket that cannot
    // obtain a stream expires unclaimed, so the controller knows it never started.
    let member = load_membership(root, Role::Worker)?;
    let channel = capsid_cluster_protocol::attachment_connect(
        root,
        &member.cluster,
        member.credentials(),
        &Claim {
            session,
            ticket: ticket.id,
        },
    )
    .await?;
    answer(root, session, ticket, channel, management).await
}

pub(crate) async fn answer<
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
>(
    root: &Path,
    session: WorkerSession,
    ticket: Ticket,
    mut channel: T,
    management: ManagementHandle,
) -> Result<()> {
    let directory = root.to_owned();
    let prepared =
        tokio::task::spawn_blocking(move || prepare(&directory, session, &ticket)).await?;
    let failure = prepared.as_ref().err().map(|error| Failure {
        busy: error.category() == Category::Conflict,
        message: reason::of(&error),
    });
    write_frame(&mut channel, &Handshake { failure })
        .await
        .map_err(|error| Error::from(error).context("sending attachment handshake"))?;
    match prepared {
        Ok(prepared) => transfer(root, prepared, channel, management).await,
        Err(error) => {
            // Dropping a peer tunnel can discard its buffered final frame.
            let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, channel.shutdown()).await;
            Err(error)
        }
    }
}

async fn transfer<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static>(
    root: &Path,
    prepared: Prepared,
    mut channel: T,
    management: ManagementHandle,
) -> Result<()> {
    match prepared {
        Prepared::WorkspaceData(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            net::relay_until_eof(&mut channel, &mut guest).await?;
        }
        Prepared::Tcp(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            net::relay_framed(&mut channel, &mut guest).await?;
        }
        Prepared::Managed {
            request,
            id,
            staging,
        } => managed(root, request, id, staging, channel, management).await?,
        Prepared::Result(bytes) => {
            channel.write_all(&bytes).await?;
            channel.shutdown().await?;
        }
        Prepared::Stream(socket) => {
            let mut guest = tokio::net::UnixStream::from_std(socket)?;
            net::copy(&mut channel, &mut guest).await?;
        }
    }
    Ok(())
}

async fn managed<T>(
    root: &Path,
    request: copy::Request,
    id: AttemptId,
    staging: PathBuf,
    mut channel: T,
    management: ManagementHandle,
) -> Result<()>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let acquiring = {
        let (root, request, cancel) = (root.to_owned(), request.clone(), cancel.clone());
        tokio::task::spawn_blocking(move || {
            wait_management_image(&root, id, &cancel)?;
            management.acquire(id, request, cancel)
        })
    };
    let owner = match acquiring.await? {
        Ok(owner) => owner,
        Err(error) => {
            let rejection = copy::Response::Rejected {
                message: reason::of(&error),
            };
            write_frame(&mut channel, &rejection).await?;
            channel.shutdown().await?;
            return Ok(());
        }
    };
    // Claim the transport before bootstrap; the public client may stage input
    // while the bounded helper is starting.
    write_frame(&mut channel, &copy::Response::Ready).await?;
    let (mut channel, result) = tokio::task::spawn_blocking(move || {
        let result = transfer::run(&mut channel, staging, request, &owner, cancel);
        (channel, result)
    })
    .await?;
    let closed =
        capsid_host::with_deadline(SHUTDOWN_TIMEOUT, "attachment shutdown", channel.shutdown())
            .await;
    result?;
    Ok(closed??)
}

fn wait_management_image(root: &Path, id: AttemptId, cancel: &CancellationToken) -> Result<()> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    loop {
        if cancel.is_cancelled() {
            return Err(Error::busy("attachment was cancelled"));
        }

        let intent = journal
            .list_management_intents()?
            .into_iter()
            .find(|intent| intent.id == id)
            .ok_or_else(|| {
                Error::not_found("management grant was retired before image installation")
            })?;
        if intent.desired != Desired::Open
            || UnixMillis::now().reached(intent.expires_ms)
            || journal
                .list_management_observations(intent.instance)?
                .iter()
                .any(|observation| observation.id == id && observation.state.terminated())
        {
            return Err(Error::denied(
                "management grant closed before image installation",
            ));
        }

        if intent
            .runtime_image
            .as_ref()
            .is_none_or(|image| root.image(image).manifest().is_file())
        {
            return Ok(());
        }

        thread::sleep(IMAGE_INTERVAL);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_workspace_channel_cannot_execute_or_stop_an_application() {
        for action in [
            capsid_protocol::GuestAction::Exec {
                argv: vec!["/bin/sh".into()],
                overrides: Default::default(),
            },
            capsid_protocol::GuestAction::Stop { grace_ms: 0 },
            capsid_protocol::GuestAction::ManageFiles { user: "0".into() },
        ] {
            assert!(
                matches!(validate_workspace_action(&action), Err(error) if error.category() == Category::PermissionDenied)
            );
        }
        assert!(validate_workspace_action(&capsid_protocol::GuestAction::Capabilities).is_ok());
    }
}
