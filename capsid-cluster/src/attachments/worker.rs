use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroU16,
    os::unix::net::UnixStream,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

use capsid_attachment::{
    self as attachment, AttachmentPoll, Destination, Failure, MAX_DATA_STREAMS_PER_NODE,
    MAX_LOG_WAIT, Operation, Target, Ticket, direct::Handshake, ledger,
};
use capsid_attempt::{Snapshot, SupervisorConfig};
use capsid_cluster_protocol::Claim;
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic, diagnostic::Repeated, len_u64};
use capsid_durable_storage::{Shards, Turn};
use capsid_error::{Error, Result};
use capsid_guest_gateway::Streams;
use capsid_host::{
    AttemptDir, StateRoot,
    net::{self, write_frame},
};
use capsid_ledger_storage::Ledgers;
use capsid_membership::{MemberLink, load_membership};
use capsid_model::{
    AttemptId, CallId, DesiredState, Instance, LedgerId, NodeId, ObservedState, ProjectId,
    RequestId, TicketId, Validate,
    cluster::{Role, WorkerSession},
    logs::RetainedLog,
    management as remote,
    time::UnixMillis,
};
use capsid_protocol::{GuestResult, MAX_RESULT_CHUNK, copy, forwarding, ports, reason, session};
use capsid_runtime::{Channel, DeadlineStream};
use capsid_worker::management::transfer;
use capsid_worker_journal::WorkerJournal;
use capsid_workspace_host::{data, storage};
use serde::Serialize;
use tokio::{
    io::{self, AsyncWriteExt},
    net::UnixStream as TokioUnixStream,
    task::{self, JoinSet},
    time,
};
use tokio_util::sync::CancellationToken;

use crate::{
    attachments::direct_worker,
    enrolled::ManagementHandle,
    polling::{SessionPoller, SessionWork},
};

// How long the loop waits after an error.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

// How often a read that waits looks at the log.
const LOG_INTERVAL: Duration = Duration::from_millis(50);

const IMAGE_INTERVAL: Duration = Duration::from_millis(100);

const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

const GUEST_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

// What a worker serves attachments from besides its attempts.
#[derive(Clone)]
pub struct Handles {
    pub streams: Streams,
    pub shards: Shards,
    pub ledgers: Ledgers,
}

pub struct Attachments {
    poller: SessionPoller<WorkerSession>,
    link: MemberLink,
    handles: Handles,
}

impl Attachments {
    pub fn start(
        root: StateRoot,
        link: MemberLink,
        management: ManagementHandle,
        handles: Handles,
    ) -> Self {
        let work = Tickets {
            root,
            link: link.clone(),
            management,
            handles: handles.clone(),
            channels: JoinSet::new(),
            active: BTreeMap::new(),
            poll_error: Repeated::default(),
        };
        Self {
            poller: SessionPoller::start("worker attachment poll", work),
            link,
            handles,
        }
    }

    pub fn direct(&self, management: ManagementHandle) -> direct_worker::Context {
        direct_worker::Context {
            current: self.poller.subscribe(),
            management,
            link: self.link.clone(),
            handles: self.handles.clone(),
        }
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        self.poller.update(session);
    }

    pub async fn shutdown(self) -> Result<()> {
        self.poller.shutdown().await
    }
}

struct Tickets {
    root: StateRoot,
    link: MemberLink,
    management: ManagementHandle,
    handles: Handles,
    channels: JoinSet<TicketId>,
    // Ticket identifiers in flight, mapped to whether each one moves data.
    active: BTreeMap<TicketId, bool>,
    poll_error: Repeated,
}

impl Tickets {
    fn report(&mut self, result: &Result<Vec<Ticket>>) {
        let failure = result.as_ref().err().map(reason::of);
        self.poll_error.update("worker attachment poll", failure);
    }

    fn serve(&mut self, session: WorkerSession, ticket: Ticket) {
        let data = ticket.operation.is_data();
        let limit = if data {
            MAX_DATA_STREAMS_PER_NODE
        } else {
            attachment::MAX_STREAMS_PER_NODE
        };
        if self.active.values().filter(|value| **value == data).count() >= limit
            || self.active.insert(ticket.id, data).is_some()
        {
            return;
        }

        let root = self.root.clone();
        let (management, handles) = (self.management.clone(), self.handles.clone());
        self.channels.spawn(async move {
            let id = ticket.id;
            if let Err(error) = serve(&root, session, ticket, management, handles).await {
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

        let result = self.link.call(&AttachmentPoll { session }).await;
        self.report(&result);
        match result {
            Ok(tickets) => {
                for ticket in tickets {
                    self.serve(session, ticket);
                }
            }
            Err(_) => time::sleep(RETRY_INTERVAL).await,
        }
    }

    async fn reset(&mut self) {
        self.channels.shutdown().await;
        self.active.clear();
    }
}

pub enum Prepared {
    Tcp(UnixStream),
    Managed {
        request: copy::Request,
        id: AttemptId,
        staging: PathBuf,
    },
    WorkspaceData(UnixStream),
    Result(Vec<u8>),
    Stream {
        key: (AttemptId, CallId),
        offset: u64,
        wait: Duration,
    },
    Guest(UnixStream),
    // The operator's calls count as this worker's own.
    Ledger {
        project: ProjectId,
        from: NodeId,
        ledger: LedgerId,
    },
}

fn ended(directory: &AttemptDir) -> Result<bool> {
    let snapshot: Option<Snapshot> = capsid_host::read_json_optional(&directory.status())?;
    Ok(snapshot.is_some_and(|snapshot| {
        matches!(
            snapshot.observed,
            ObservedState::Stopped { .. }
                | ObservedState::Failed { .. }
                | ObservedState::Unknown { .. }
                | ObservedState::Removed
        )
    }))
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

pub fn prepare(root: &StateRoot, session: WorkerSession, ticket: &Ticket) -> Result<Prepared> {
    if let Operation::WorkspaceClient { action, .. } = &ticket.operation {
        validate_workspace_action(action)?;
    }

    let journal = WorkerJournal::open(&root.worker_db())?;
    let node = ticket.target.node();
    if journal.node_id()? != node || node != session.node {
        return Err(Error::denied("attachment belongs to another node"));
    }

    let target = match (&ticket.target, &ticket.operation) {
        (Destination::Worker { project, node }, Operation::Ledger { ledger }) => {
            return Ok(Prepared::Ledger {
                project: *project,
                from: *node,
                ledger: *ledger,
            });
        }
        (Destination::Attempt(target), operation)
            if !matches!(operation, Operation::Ledger { .. }) =>
        {
            target
        }
        _ => {
            return Err(Error::denied(
                "the attachment's operation does not fit its destination",
            ));
        }
    };
    let instance = journal.find_execution_instance(target.instance)?;
    if let Operation::ManagedCopy { request_id, action } = &ticket.operation {
        return prepare_managed(root, &journal, &instance, target, *request_id, action);
    }

    if !journal
        .list_execution_attempts(instance.id)?
        .iter()
        .any(|a| a.id == target.attempt)
    {
        return Err(Error::denied(
            "attachment attempt is not in accepted worker intent",
        ));
    }

    let directory = root.attempt(target.attempt);
    if let Operation::Logs {
        offset,
        stream,
        wait_ms,
    } = ticket.operation
    {
        let deadline = Instant::now() + Duration::from_millis(wait_ms).min(MAX_LOG_WAIT);
        loop {
            // Read before the log, so an attempt that ends has all its output.
            let ended = ended(&directory)?;
            // An attempt that has not started its application has no output yet.
            let log = capsid_host::read_json_optional::<RetainedLog>(
                &directory.join(stream.file_name()),
            )?
            .unwrap_or_default();
            log.validate()?;
            if log.end > offset || ended || Instant::now() >= deadline {
                return framed(&log.chunk(offset));
            }

            thread::sleep(LOG_INTERVAL);
        }
    }

    if let Operation::Result { offset } = ticket.operation {
        return framed(&match fs::read(directory.result()).ignore_not_found()? {
            Some(result) => GuestResult::result_chunk(&result, offset),
            None => GuestResult::NoResult,
        });
    }

    if let Operation::Stream {
        call,
        offset,
        wait_ms,
    } = ticket.operation
    {
        return Ok(Prepared::Stream {
            key: (target.attempt, call),
            offset,
            wait: Duration::from_millis(wait_ms).min(MAX_LOG_WAIT),
        });
    }

    if instance.attempt != target.attempt || instance.desired != DesiredState::Running {
        return Err(Error::denied(
            "attachment attempt is no longer current and running",
        ));
    }

    let snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
    if snapshot.attempt != target.attempt
        || snapshot.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::process_is_live(&snapshot.supervisor)?
    {
        return Err(Error::busy("attachment VM supervisor is not live"));
    }

    let config: SupervisorConfig = capsid_host::read_json(&directory.supervisor())?;
    let running = Running {
        root,
        ticket,
        target,
        instance: &instance,
        snapshot: &snapshot,
        config: &config,
        socket: Channel::of(root, &config.launch()),
    };
    running.prepare()
}

fn prepare_managed(
    root: &StateRoot,
    journal: &WorkerJournal,
    instance: &Instance,
    target: &Target,
    request_id: RequestId,
    action: &copy::Action,
) -> Result<Prepared> {
    action.validate()?;
    let intent = journal
        .get_management_intent(target.attempt)?
        .ok_or_else(|| Error::denied("management attachment has no accepted grant"))?;
    if intent.instance != instance.id
        || intent.request != request_id
        || intent.action_digest != remote::action_digest(action)?
        || !intent.open_at(UnixMillis::now())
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
        staging: root.management_attempt(intent.id),
    })
}

struct Running<'a> {
    root: &'a StateRoot,
    ticket: &'a Ticket,
    target: &'a Target,
    instance: &'a Instance,
    snapshot: &'a Snapshot,
    config: &'a SupervisorConfig,
    socket: Channel,
}

impl Running<'_> {
    fn prepare(&self) -> Result<Prepared> {
        let attempt = self.target.attempt;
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
                let mut wire = self.socket.connect(ports::COPY, GUEST_CONNECT_TIMEOUT)?;
                capsid_protocol::write_frame(
                    &mut wire,
                    &copy::Request {
                        version: capsid_protocol::VERSION,
                        attempt_id: attempt,
                        request_id: *request_id,
                        action: action.clone(),
                    },
                )?;
                Ok(Prepared::Guest(detach(wire)?))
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
                let mut wire = self.socket.connect(ports::SESSION, GUEST_CONNECT_TIMEOUT)?;
                capsid_protocol::write_frame(
                    &mut wire,
                    &session::Attach {
                        version: capsid_protocol::VERSION,
                        attempt_id: attempt,
                        exec_id: exec_id.clone(),
                        offset: *offset,
                    },
                )?;
                // The controller consumes the guest's first event before upgrading the public API.
                Ok(Prepared::Guest(detach(wire)?))
            }
            Operation::ManagedCopy { .. }
            | Operation::Logs { .. }
            | Operation::Result { .. }
            | Operation::Stream { .. }
            | Operation::Ledger { .. } => Err(Error::internal(
                "attachment operation reached application execution",
            )),
        }
    }

    fn tcp(&self, port: NonZeroU16) -> Result<Prepared> {
        let attempt = self.target.attempt;
        let instance = self.instance;
        if !instance.spec.declares_port(port)
            || !self
                .snapshot
                .observed
                .serves_traffic(instance.spec.process.readiness.is_some())
            || self.config.instance != instance.id
            || self.config.attempt != attempt
            || self.config.spec != instance.spec
        {
            return Err(Error::denied(
                "TCP attachment requires the current ready attempt and declared port",
            ));
        }

        let mut wire = self
            .socket
            .connect(ports::FORWARDING, forwarding::CONNECT_TIMEOUT)?;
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
    root: &StateRoot,
    session: WorkerSession,
    ticket: Ticket,
    management: ManagementHandle,
    handles: Handles,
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
    answer(root, session, ticket, channel, management, &handles).await
}

// A connection to a durable sandbox's class port counts as its requests,
// and for a serial class waits for the key's turn, which it holds while it
// is open.
async fn enter(shards: &Shards, ticket: &Ticket) -> Result<Option<Turn>> {
    let (Operation::Tcp { port }, Destination::Attempt(target)) =
        (&ticket.operation, &ticket.target)
    else {
        return Ok(None);
    };
    let port = *port;
    match shards.seat(target.instance) {
        Some(seat) if seat.port == port => Ok(Some(shards.keys().enter(&seat).await?)),
        _ => Ok(None),
    }
}

pub async fn answer<T: io::AsyncRead + io::AsyncWrite + Unpin + Send + 'static>(
    root: &StateRoot,
    session: WorkerSession,
    ticket: Ticket,
    mut channel: T,
    management: ManagementHandle,
    handles: &Handles,
) -> Result<()> {
    let (_turn, prepared) = match enter(&handles.shards, &ticket).await {
        Ok(turn) => {
            let directory = root.to_owned();
            let prepared =
                task::spawn_blocking(move || prepare(&directory, session, &ticket)).await?;
            (turn, prepared)
        }
        Err(error) => (None, Err(error)),
    };
    let failure = prepared.as_ref().err().map(|error| Failure {
        category: error.category(),
        message: reason::of(&error),
    });
    write_frame(&mut channel, &Handshake { failure })
        .await
        .map_err(|error| {
            let error = Error::from(error);
            Error::failure(error.category(), "sending attachment handshake").with_source(error)
        })?;
    match prepared {
        Ok(prepared) => transfer(root, prepared, channel, management, handles).await,
        Err(error) => {
            // Dropping a peer tunnel can discard its buffered final frame.
            let _ = time::timeout(SHUTDOWN_TIMEOUT, channel.shutdown()).await;
            Err(error)
        }
    }
}

async fn transfer<T: io::AsyncRead + io::AsyncWrite + Unpin + Send + 'static>(
    root: &StateRoot,
    prepared: Prepared,
    mut channel: T,
    management: ManagementHandle,
    handles: &Handles,
) -> Result<()> {
    match prepared {
        Prepared::Ledger {
            project,
            from,
            ledger,
        } => {
            let (call, bodies) = ledger::read_call(&mut channel).await?;
            let ledgers = &handles.ledgers;
            // A worker that has no route yet answers busy from `call`.
            let answered = if ledgers
                .route_of(ledger)
                .is_some_and(|route| route.project != project)
            {
                Err(Error::not_found(format!(
                    "ledger {ledger} is not in this project"
                )))
            } else {
                ledgers.call(from, ledger, call, bodies).await
            };
            ledger::answer(&mut channel, answered).await?;
        }
        Prepared::WorkspaceData(socket) => {
            let mut guest = TokioUnixStream::from_std(socket)?;
            net::relay_until_eof(&mut channel, &mut guest).await?;
        }
        Prepared::Tcp(socket) => {
            let mut guest = TokioUnixStream::from_std(socket)?;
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
        Prepared::Stream { key, offset, wait } => {
            let deadline = time::Instant::now() + wait;
            match handles.streams.read(key, offset, deadline).await {
                Ok(bytes) => {
                    let mut offset = offset;
                    // An empty frame is the last one.
                    for chunk in bytes.chunks(MAX_RESULT_CHUNK).chain([&[][..]]) {
                        let frame = GuestResult::Stream {
                            offset,
                            bytes: chunk.to_vec(),
                        };
                        write_frame(&mut channel, &frame).await?;
                        offset += len_u64(chunk.len());
                    }
                }
                Err(error) => {
                    let frame = GuestResult::Error {
                        category: error.category(),
                        message: reason::of(&error),
                    };
                    write_frame(&mut channel, &frame).await?;
                }
            }

            channel.shutdown().await?;
        }
        Prepared::Guest(socket) => {
            let mut guest = TokioUnixStream::from_std(socket)?;
            net::copy(&mut channel, &mut guest).await?;
        }
    }
    Ok(())
}

async fn managed<T>(
    root: &StateRoot,
    request: copy::Request,
    id: AttemptId,
    staging: PathBuf,
    mut channel: T,
    management: ManagementHandle,
) -> Result<()>
where
    T: io::AsyncRead + io::AsyncWrite + Unpin + Send + 'static,
{
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let acquiring = {
        let (root, request, cancel) = (root.to_owned(), request.clone(), cancel.clone());
        task::spawn_blocking(move || {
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
    let (mut channel, result) = task::spawn_blocking(move || {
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

fn wait_management_image(
    root: &StateRoot,
    id: AttemptId,
    cancel: &CancellationToken,
) -> Result<()> {
    let journal = WorkerJournal::open(&root.worker_db())?;
    loop {
        if cancel.is_cancelled() {
            return Err(Error::busy("attachment was cancelled"));
        }

        let intent = journal.get_management_intent(id)?.ok_or_else(|| {
            Error::not_found("management grant was retired before image installation")
        })?;
        if !intent.open_at(UnixMillis::now())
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
    use capsid_core::{Category, testing::Result as TestResult};
    use capsid_model::{execution::Delivery, logs::LogStream};
    use capsid_store::{testing, testing::new_instance};

    use super::*;

    // The worker trusts a ticket only for an attempt its own journal accepted
    // for that instance, on its own node.
    #[test]
    fn test_a_ticket_for_an_attempt_of_another_instance_or_node_is_refused() -> TestResult {
        let temporary = tempfile::tempdir()?;
        let root = &StateRoot::new(temporary.path());
        let (mut journal, session) = testing::enrolled_journal(&root.worker_db())?;
        let mut source = testing::store()?;
        let mut accepted = Vec::new();
        for name in ["owned", "foreign"] {
            accepted.push(
                source
                    .create_instance(
                        new_instance(RequestId::new(), testing::small_spec(name)).on(session.node),
                    )?
                    .instance,
            );
        }
        let mut receipt = None;
        while let Some(command) = source.worker_command(session.node, receipt.as_ref())? {
            receipt = Some(journal.accept_execution(&Delivery { session, command })?);
        }
        let ticket = |target: Target| Ticket {
            id: TicketId::new(),
            target: Destination::Attempt(target),
            operation: Operation::Logs {
                offset: 0,
                stream: LogStream::Application,
                wait_ms: 0,
            },
        };
        let crossed = ticket(Target {
            project: ProjectId::DEFAULT,
            node: session.node,
            instance: accepted[0].id,
            attempt: accepted[1].attempt,
        });
        let refused = prepare(root, session, &crossed)
            .err()
            .ok_or("a crossed attempt was prepared")?;
        assert!(
            refused
                .to_string()
                .contains("not in accepted worker intent"),
            "{refused}"
        );
        let elsewhere = ticket(Target {
            project: ProjectId::DEFAULT,
            node: NodeId::new(),
            instance: accepted[0].id,
            attempt: accepted[0].attempt,
        });
        let refused = prepare(root, session, &elsewhere)
            .err()
            .ok_or("another node's ticket was prepared")?;
        assert!(refused.to_string().contains("another node"), "{refused}");
        prepare(
            root,
            session,
            &ticket(Target {
                project: ProjectId::DEFAULT,
                node: session.node,
                instance: accepted[0].id,
                attempt: accepted[0].attempt,
            }),
        )?;
        let worker = |operation| Ticket {
            id: TicketId::new(),
            target: Destination::Worker {
                project: ProjectId::DEFAULT,
                node: session.node,
            },
            operation,
        };
        let ledger = LedgerId::new();
        assert!(matches!(
            prepare(root, session, &worker(Operation::Ledger { ledger }))?,
            Prepared::Ledger { ledger: prepared, .. } if prepared == ledger
        ));
        let refused = prepare(root, session, &worker(Operation::Result { offset: 0 }))
            .err()
            .ok_or("a worker ticket reached an attempt")?;
        assert!(refused.to_string().contains("does not fit"), "{refused}");
        Ok(())
    }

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
