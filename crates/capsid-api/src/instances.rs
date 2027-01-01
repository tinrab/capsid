use std::{collections::BTreeSet, time::Duration};

use axum::{
    Json,
    extract::{ConnectInfo, DefaultBodyLimit, Path, Query, Request},
    handler::Handler as _,
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_attachment::{
    Operation as AttachmentOperation, Target,
    direct::Held,
    selection::{Purpose, Selection},
};
use capsid_controller::reject_internal;
use capsid_core::{
    len_u64,
    units::{MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::read_body;
use capsid_model::{
    Attempt, AttemptId, Instance, Operation, OperationId, RequestId, Runtime,
    access::ObjectKind,
    admission::Operation as AdmissionOperation,
    api::{
        CopyRequest, CreateRequest, Creation, EXEC_PROTOCOL, ExecRequest, FILES_PROTOCOL,
        InstanceRequest, RemoveRequest, RunRequest, SignalRequest, route,
    },
    change::ChangeRequest,
    files::{FsOperation, FsReply, FsRequest},
    logs::LogStream,
    placement::Pending,
    run::{MAX_RESULT_BYTES, RunIntent, RunResponse},
};
use capsid_protocol::{GuestAction, GuestResult, MAX_FRAME_BYTES, copy, fs};
use capsid_runtime::label;
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    time,
};

use crate::{
    ApiState, PeerSocket,
    access::{Access, Routes, collection, record},
    admission,
    attachments::{self, Client},
    control::instances::{self as control, StartReply},
    octet_stream,
    pages::{InstanceQuery, Listed},
    tcp,
};

const START_REDIRECT_TIMEOUT: Duration = Duration::from_secs(10);

const START_RETRY_INTERVAL: Duration = Duration::from_millis(50);

const CHANGE_TIMEOUT: Duration = Duration::from_secs(20);

const CHANGE_INTERVAL: Duration = Duration::from_millis(50);

const COPY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// A write's data, base64 in JSON, and the rest of the request.
const MAX_FS_BODY_BYTES: usize = bytes_usize(2 * MIB);

const WORKER_TIMEOUT: Duration = Duration::from_secs(5);

const WORKER_INTERVAL: Duration = Duration::from_millis(200);

// How often a read that waits asks the guest, at first and after a while.
const READ_INTERVAL: Duration = Duration::from_millis(20);

const MAX_READ_INTERVAL: Duration = Duration::from_millis(500);

const MAX_READ_TIMEOUT: Duration = Duration::from_secs(10);

async fn create(state: ApiState, Json(mut request): Json<CreateRequest>) -> Result<Json<Creation>> {
    let name = request.spec.name.to_string();
    request.spec = admission::admit(
        &state,
        AdmissionOperation::Create,
        request.request_id,
        name,
        request.spec,
    )
    .await?;
    state.reply(control::Create { request }).await
}

async fn run_status(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<RunResponse>> {
    state.reply(control::RunStatus { request_id: id }).await
}

async fn cancel_run(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<RunIntent>> {
    state.reply(control::CancelRun { request_id: id }).await
}

async fn run(state: ApiState, Json(mut request): Json<RunRequest>) -> Result<Json<RunResponse>> {
    let name = request.run.name.to_string();
    request.run = admission::admit(
        &state,
        AdmissionOperation::Run,
        request.request_id,
        name,
        request.run,
    )
    .await?;
    state.reply(control::Run { request }).await
}

async fn list(state: ApiState, Query(query): Query<InstanceQuery>) -> Result<Listed<Instance>> {
    state.call(control::List { query }).await.map(Listed)
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Instance>> {
    state.reply(control::Get { target }).await
}

async fn inspect_operation(
    state: ApiState,
    Path(id): Path<OperationId>,
) -> Result<Json<Operation>> {
    state.reply(control::GetOperation { id }).await
}

async fn stop(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state.reply(control::Stop { target, request }).await
}

async fn set(
    state: ApiState,
    Path(target): Path<String>,
    Json(mut request): Json<ChangeRequest>,
) -> Result<Json<Instance>> {
    request.change = admission::admit(
        &state,
        AdmissionOperation::Change,
        request.request_id,
        target.clone(),
        request.change,
    )
    .await?;
    let id = state.call(control::Set { target, request }).await?.id;
    // Who closes a network relies on it from the answer on.
    let changed = capsid_host::poll_until_async(CHANGE_TIMEOUT, CHANGE_INTERVAL, || async {
        state.call(control::GetAsChanged { id }).await
    })
    .await?;
    changed.map(Json).ok_or_else(|| {
        Error::timed_out(
            "the change is recorded, but the sandbox doesn't run with it yet; repeat the request to wait on",
        )
    })
}

async fn start(
    state: ApiState,
    Path(mut target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    let deadline = time::Instant::now() + START_REDIRECT_TIMEOUT;
    loop {
        let reply = state
            .call(control::Start {
                target,
                request: request.clone(),
            })
            .await?;
        match reply {
            StartReply::Accepted { operation } => return Ok(Json(operation)),
            StartReply::Waiting { instance } => target = instance.to_string(),
        }

        if time::Instant::now() >= deadline {
            return Err(Error::conflict(
                "previous attempt cleanup is pending; retry the original start request",
            ));
        }

        time::sleep(START_RETRY_INTERVAL).await;
    }
}

async fn sleep(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state.reply(control::Sleep { target, request }).await
}

async fn wake(state: ApiState, Path(target): Path<String>) -> Result<Json<Instance>> {
    state.wake(target).await.map(Json)
}

async fn list_attempts(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Attempt>>> {
    state.reply(control::ListAttempts { target }).await
}

async fn inspect_attempt(
    state: ApiState,
    Path((target, attempt)): Path<(String, AttemptId)>,
) -> Result<Json<Attempt>> {
    state.reply(control::GetAttempt { target, attempt }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Operation>> {
    state.reply(control::Remove { target, request }).await
}

async fn exec(
    state: ApiState,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecRequest>,
) -> Result<Response> {
    reject_internal(request.request_id)?;
    let selection = state
        .attachment_target(target, request.expected_attempt, Purpose::Command)
        .await?;
    if !request.bundles.is_empty() {
        attachments::deliver_bundles(&state, &selection, request.bundles).await?;
    }

    state
        .guest_control(
            selection,
            request.request_id.to_string(),
            GuestAction::Exec {
                argv: request.argv,
                overrides: request.overrides,
                options: request.options,
                initial_size: request.initial_size,
            },
            attachments::accepts_proxy(&headers),
        )
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AttachQuery {
    attempt: Option<AttemptId>,

    #[serde(default)]
    offset: u64,
}

async fn exec_attach(
    state: ApiState,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path((target, id)): Path<(String, RequestId)>,
    Query(query): Query<AttachQuery>,
    mut request: Request,
) -> Result<Response> {
    let client = Client::accept(&mut request, &peer, EXEC_PROTOCOL, "streaming exec")?;
    let permit = state.session(&state.session_permits, "streaming attachment")?;
    let selection = state
        .attachment_target(target, query.attempt, Purpose::Command)
        .await?;
    attachments::attach_session(&state, selection, id, query.offset, client, permit).await
}

async fn copy_files(
    state: ApiState,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path(target): Path<String>,
    mut request: Request,
) -> Result<Response> {
    let client = Client::accept(&mut request, &peer, FILES_PROTOCOL, "file copy")?;
    let permit = state.session(&state.copies, "file copy")?;
    let bytes = capsid_host::with_deadline(
        COPY_REQUEST_TIMEOUT,
        "copy request body",
        read_body(request.into_body(), MAX_FRAME_BYTES, "a copy request"),
    )
    .await??;
    let request: CopyRequest = serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid copy request").with_source(error))?;
    request
        .action
        .validate()
        .map_err(|error| Error::invalid("invalid copy request").with_source(error))?;
    match request.action {
        copy::Action::Layer => {
            return Err(Error::invalid(
                "a sandbox's changes leave through `capsid commit`, not a file copy",
            ));
        }
        copy::Action::Fs { .. } => {
            return Err(Error::invalid(
                "an operation on one file goes to the instance's `fs` route",
            ));
        }
        copy::Action::Tree { .. } => {
            return Err(Error::invalid(
                "a new version of a dataset leaves the sandbox when its program succeeds",
            ));
        }
        copy::Action::Download { .. } | copy::Action::Upload { .. } => {}
    }

    attachments::open_copy(state, target, request, client, permit).await
}

async fn files(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<FsRequest>,
) -> Result<Json<FsReply>> {
    state
        .file_operation(target, request.expected_attempt, request.operation)
        .await
        .map(Json)
}

impl ApiState {
    // Runs one operation on a running sandbox's files through its guest's
    // copy service: a write's data follows the request on the channel, and a
    // read's follows the reply.
    pub(crate) async fn file_operation(
        &self,
        target: String,
        expected_attempt: Option<AttemptId>,
        operation: FsOperation,
    ) -> Result<FsReply> {
        let (operation, sent) = operation.into_guest();
        operation.validate()?;
        let Selection::Worker { target } = self
            .attachment_target(target, expected_attempt, Purpose::Files)
            .await?
        else {
            return Err(Error::internal("a file operation selected no worker"));
        };
        let action = copy::Action::Fs { operation };
        let mut channel = self
            .cluster
            .attachments
            .open(
                target,
                AttachmentOperation::Copy {
                    request_id: RequestId::new(),
                    action,
                },
            )
            .await?;
        capsid_host::with_deadline(fs::OPERATION_TIMEOUT, "file operation", async {
            channel.write_all(&sent).await?;
            channel.flush().await?;
            let reply: fs::Reply = channel.read_frame().await?;
            let fs::Reply::Read { length, end } = reply else {
                return reply_of(reply);
            };
            let mut data = Vec::new();
            (&mut channel).take(length).read_to_end(&mut data).await?;
            if len_u64(data.len()) != length {
                return Err(Error::internal("a file read ended before its data"));
            }
            Ok(FsReply::Read { data, end })
        })
        .await?
    }
}

fn reply_of(reply: fs::Reply) -> Result<FsReply> {
    match reply {
        fs::Reply::Stat { entry } => Ok(FsReply::Stat { entry }),
        fs::Reply::Listed { entries, next } => Ok(FsReply::Listed { entries, next }),
        fs::Reply::Done => Ok(FsReply::Done),
        fs::Reply::Failed { failure, reason } => Err(Error::failure(failure, reason)),
        fs::Reply::Read { .. } => Err(Error::internal("a file read lost its data")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutputQuery {
    attempt: Option<AttemptId>,

    #[serde(default)]
    offset: u64,

    #[serde(default)]
    wait_ms: u64,
}

async fn exec_output(
    state: ApiState,
    Path((target, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<OutputQuery>,
) -> Result<Response> {
    let read = CommandRead {
        id,
        offset: query.offset,
        wait: Duration::from_millis(query.wait_ms),
    };
    read.answer(&state, target, query.attempt, &headers).await
}

// A read of what a command wrote from `offset` on, which waits up to `wait`
// for something new or the command's exit.
pub(crate) struct CommandRead {
    pub(crate) id: RequestId,

    pub(crate) offset: u64,

    pub(crate) wait: Duration,
}

impl CommandRead {
    pub(crate) async fn answer(
        self,
        state: &ApiState,
        target: String,
        attempt: Option<AttemptId>,
        headers: &HeaderMap,
    ) -> Result<Response> {
        let action = GuestAction::ExecRead {
            exec_id: self.id.to_string(),
            offset: self.offset,
        };
        let deadline = time::Instant::now() + self.wait.min(MAX_READ_TIMEOUT);
        let selection = state
            .attachment_target(target, attempt, Purpose::Command)
            .await?;
        let proxy = attachments::accepts_proxy(headers);
        if let Selection::Worker { target } = &selection
            && state.relay_plan(target.node, proxy).await?.is_some()
        {
            return state
                .guest_control(selection, label::EXEC_READ.into(), action, proxy)
                .await;
        }

        let mut pause = READ_INTERVAL;
        loop {
            let result = state
                .guest_result(selection.clone(), label::EXEC_READ.into(), action.clone())
                .await?;
            let idle = matches!(
                &result,
                GuestResult::Exec { output } if output.is_empty() && output.exit.is_none()
            );
            if !idle || time::Instant::now() + pause > deadline {
                return Ok(Json(result).into_response());
            }

            time::sleep(pause).await;
            pause = (pause * 2).min(MAX_READ_INTERVAL);
        }
    }
}

async fn exec_signal(
    state: ApiState,
    Path((target, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Json(request): Json<SignalRequest>,
) -> Result<Response> {
    let selection = state
        .attachment_target(target, request.expected_attempt, Purpose::Command)
        .await?;
    let action = GuestAction::ExecSignal {
        exec_id: id.to_string(),
        signal: request.signal,
    };
    let proxy = attachments::accepts_proxy(&headers);
    state
        .guest_control(selection, label::EXEC_SIGNAL.into(), action, proxy)
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogQuery {
    #[serde(default)]
    offset: u64,

    #[serde(default)]
    serial: bool,

    attempt: Option<AttemptId>,

    #[serde(default)]
    wait_ms: u64,
}

async fn logs(
    state: ApiState,
    Path(target): Path<String>,
    headers: HeaderMap,
    Query(query): Query<LogQuery>,
) -> Result<Response> {
    let (offset, stream) = (query.offset, LogStream::selected(query.serial));
    match state
        .attachment_target(target, query.attempt, Purpose::Logs { offset, stream })
        .await?
    {
        Selection::Complete { result } => Ok(Json(result).into_response()),
        Selection::Worker { target } => {
            let operation = AttachmentOperation::Logs {
                offset,
                stream,
                wait_ms: query.wait_ms,
            };
            if let Some(plan) = state
                .relay_plan(target.node, attachments::accepts_proxy(&headers))
                .await?
            {
                return state
                    .delegate(plan, target, operation, Held::slot(()))
                    .await;
            }

            let result = state.cluster.attachments.request(target, operation).await?;
            Ok(Json(result).into_response())
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResultQuery {
    attempt: Option<AttemptId>,
}

async fn result(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ResultQuery>,
) -> Result<Response> {
    match state
        .attachment_target(target, query.attempt, Purpose::Result)
        .await?
    {
        Selection::Worker { target } => Ok(octet_stream(read_result(&state, target).await?)),
        Selection::Complete { .. } => Err(Error::internal("a result selection is never complete")),
    }
}

async fn read_result(state: &ApiState, target: Target) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let chunk = state
            .cluster
            .attachments
            .request(
                target.clone(),
                AttachmentOperation::Result {
                    offset: len_u64(bytes.len()),
                },
            )
            .await?;
        match chunk {
            GuestResult::NoResult => {
                return Err(Error::not_found(format!(
                    "attempt {} has posted no result",
                    target.attempt
                )));
            }
            GuestResult::Result {
                offset,
                size,
                bytes: part,
            } if offset == len_u64(bytes.len()) && size <= len_u64(MAX_RESULT_BYTES) => {
                bytes.extend_from_slice(&part);
                if len_u64(bytes.len()) == size {
                    return Ok(bytes);
                }
                if part.is_empty() {
                    return Err(Error::internal("the result ended before its size"));
                }
            }
            _ => return Err(Error::internal("worker sent an invalid result response")),
        }
    }
}

async fn pending(state: ApiState) -> Result<Json<Vec<Pending>>> {
    state.reply(control::ListPending).await
}

// Whoever asks starts a sandbox in one of them, so this waits for the workers
// of a controller that has just started.
async fn runtimes(state: ApiState) -> Result<Json<BTreeSet<Runtime>>> {
    let offered = capsid_host::poll_until_async(WORKER_TIMEOUT, WORKER_INTERVAL, || async {
        state.call(control::Runtimes).await
    })
    .await?;
    Ok(Json(offered.unwrap_or_default()))
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::RUNTIMES, Access::Authenticated, get(runtimes))
        .route(
            route::INSTANCES,
            collection(ObjectKind::Instance),
            post(create).get(list),
        )
        .route(
            route::PENDING,
            collection(ObjectKind::Instance).on_leader(),
            get(pending),
        )
        .route(route::RUNS, collection(ObjectKind::Instance), post(run))
        .route(
            route::RUN,
            collection(ObjectKind::Instance),
            get(run_status),
        )
        .route(
            route::RUN_CANCEL,
            collection(ObjectKind::Instance),
            post(cancel_run),
        )
        .route(route::INSTANCE, record(ObjectKind::Instance), get(inspect))
        .route(
            route::INSTANCE_STOP,
            record(ObjectKind::Instance),
            post(stop),
        )
        .route(route::INSTANCE_SET, record(ObjectKind::Instance), post(set))
        .route(
            route::INSTANCE_START,
            record(ObjectKind::Instance),
            post(start),
        )
        .route(
            route::INSTANCE_SLEEP,
            record(ObjectKind::Instance),
            post(sleep),
        )
        .route(
            route::INSTANCE_WAKE,
            record(ObjectKind::Instance).exec(),
            post(wake),
        )
        .route(
            route::INSTANCE_ATTEMPTS,
            record(ObjectKind::Instance),
            get(list_attempts),
        )
        .route(
            route::INSTANCE_ATTEMPT,
            record(ObjectKind::Instance),
            get(inspect_attempt),
        )
        .route(
            route::INSTANCE_REMOVE,
            record(ObjectKind::Instance),
            post(remove),
        )
        .route(
            route::INSTANCE_EXEC,
            record(ObjectKind::Instance).exec(),
            post(exec),
        )
        .route(
            route::INSTANCE_FILES,
            record(ObjectKind::Instance).exec(),
            post(copy_files),
        )
        .route(
            route::INSTANCE_FS,
            record(ObjectKind::Instance).exec(),
            post(files.layer(DefaultBodyLimit::max(MAX_FS_BODY_BYTES))),
        )
        .route(
            route::INSTANCE_TCP,
            record(ObjectKind::Instance).exec(),
            get(tcp::attach),
        )
        .route(
            route::INSTANCE_EXEC_OUTPUT,
            record(ObjectKind::Instance).output(),
            get(exec_output),
        )
        .route(
            route::INSTANCE_EXEC_ATTACH,
            record(ObjectKind::Instance).exec(),
            get(exec_attach),
        )
        .route(
            route::INSTANCE_EXEC_SIGNAL,
            record(ObjectKind::Instance).exec(),
            post(exec_signal),
        )
        .route(
            route::INSTANCE_LOGS,
            record(ObjectKind::Instance).output(),
            get(logs),
        )
        .route(
            route::INSTANCE_RESULT,
            record(ObjectKind::Instance).output(),
            get(result),
        )
        .route(
            route::OPERATION,
            collection(ObjectKind::Project),
            get(inspect_operation),
        )
}
