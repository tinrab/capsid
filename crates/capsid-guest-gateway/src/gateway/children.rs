use std::sync::Arc;

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::HeaderMap,
};
use capsid_authority::READ_WAIT_TIMEOUT;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_host::net::{self, request_id};
use capsid_model::{
    AttemptId, RequestId,
    guest_api::{Child, ChildCommand, ChildLogs, CommandStatus},
    kind::OWNER_HEADER,
    logs::LogStream,
    workload::Spec,
};
use capsid_protocol::{GuestResult, session::BUFFER_BYTES};
use serde::Deserialize;
use tokio::time::{self, Instant};

use crate::{
    ChildOperation, GuestOperation, GuestReply,
    gateway::{
        ATTACH_INTERVAL, Context, MAX_COMMAND_BYTES, MAX_DEFINITION_BYTES, ask,
        request::{Parameters, Reply, deadline, json_body, long_poll, parameters},
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wait {
    wait_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LogParameters {
    #[serde(default)]
    replica: u16,

    attempt: Option<AttemptId>,

    #[serde(default)]
    serial: bool,

    #[serde(default)]
    offset: u64,

    wait_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CommandParameters {
    #[serde(default)]
    replica: u16,

    attempt: Option<AttemptId>,

    #[serde(default)]
    offset: u64,

    wait_ms: Option<u64>,
}

pub(crate) async fn list(State(context): State<Arc<Context>>) -> Reply<Vec<Child>> {
    Ok(Json(child(&context, ChildOperation::List).await?))
}

pub(crate) async fn spawn(
    State(context): State<Arc<Context>>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Child> {
    let request = request_id(&headers)?;
    let owner = net::header(&headers, OWNER_HEADER, "owner object ID")?;
    let spec: Spec = json_body(body, MAX_DEFINITION_BYTES, "invalid child definition").await?;
    let operation = ChildOperation::Spawn {
        request,
        spec: Box::new(spec),
        owner,
    };
    Ok(Json(child(&context, operation).await?))
}

pub(crate) async fn inspect(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<Wait>,
) -> Reply<Child> {
    let deadline = deadline(parameters(query)?.wait_ms.unwrap_or(0));
    let context = &*context;
    let inspected = long_poll(
        deadline,
        ATTACH_INTERVAL,
        |_| child::<Child>(context, ChildOperation::Inspect { name: name.clone() }),
        Child::finished,
    )
    .await?;
    Ok(Json(inspected))
}

pub(crate) async fn remove(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply<Child> {
    let request = request_id(&headers)?;
    let operation = ChildOperation::Remove { request, name };
    Ok(Json(child(&context, operation).await?))
}

pub(crate) async fn logs(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<LogParameters>,
) -> Reply<ChildLogs> {
    let query = parameters(query)?;
    let operation = ChildOperation::Logs {
        name,
        replica: query.replica,
        attempt: query.attempt,
        stream: LogStream::selected(query.serial),
        offset: query.offset,
    };
    // Follow: wait for output past `offset`, polling the child's VM gently.
    let deadline = deadline(query.wait_ms.unwrap_or(0));
    let context = &*context;
    let logs = long_poll(
        deadline,
        ATTACH_INTERVAL,
        |_| child::<ChildLogs>(context, operation.clone()),
        |logs| !logs.text.is_empty(),
    )
    .await?;
    Ok(Json(logs))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ResultParameters {
    #[serde(default)]
    replica: u16,

    attempt: Option<AttemptId>,

    #[serde(default)]
    offset: u64,
}

// One chunk of a child's posted result; a caller reads on from `offset`
// until it has `size` bytes.
pub(crate) async fn result(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ResultParameters>,
) -> Reply<GuestResult> {
    let query = parameters(query)?;
    let operation = ChildOperation::Result {
        name,
        replica: query.replica,
        attempt: query.attempt,
        offset: query.offset,
    };
    let chunk: GuestResult = child(&context, operation).await?;
    chunk.validate()?;
    Ok(Json(chunk))
}

pub(crate) async fn exec(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<Wait>,
    headers: HeaderMap,
    body: Body,
) -> Reply<CommandStatus> {
    let request = request_id(&headers)?;
    let wait_ms = parameters(query)?.wait_ms;
    let command: Command = json_body(body, MAX_COMMAND_BYTES, "invalid command").await?;
    if command.argv.is_empty() {
        return Err(Error::invalid("command needs at least an executable"));
    }

    let deadline = deadline(wait_ms.unwrap_or_else(|| millis(READ_WAIT_TIMEOUT)));
    let operation = ChildOperation::Exec {
        request,
        name: name.clone(),
        replica: command.replica,
        argv: command.argv,
        timeout_ms: command.timeout_ms,
    };
    let started = child(&context, operation).await?;
    follow(&context, name, command.replica, request, started, deadline).await
}

pub(crate) async fn exec_output(
    State(context): State<Arc<Context>>,
    Path((name, request)): Path<(String, RequestId)>,
    query: Parameters<CommandParameters>,
) -> Reply<CommandStatus> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms.unwrap_or(0));
    let operation = ChildOperation::ExecRead {
        request,
        name: name.clone(),
        replica: query.replica,
        attempt: query.attempt,
        offset: query.offset,
    };
    let read = child(&context, operation).await?;
    follow(&context, name, query.replica, request, read, deadline).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    argv: Vec<String>,

    #[serde(default)]
    replica: u16,

    timeout_ms: Option<u64>,
}

// Reads on after `command` until the command exits, the deadline passes, or
// the output is as much as a guest keeps.
async fn follow(
    context: &Context,
    name: String,
    replica: u16,
    request: RequestId,
    mut command: ChildCommand,
    deadline: Instant,
) -> Reply<CommandStatus> {
    while command.output.exit.is_none()
        && command.output.len() < BUFFER_BYTES
        && Instant::now() < deadline
    {
        let operation = ChildOperation::ExecRead {
            request,
            name: name.clone(),
            replica,
            attempt: Some(command.attempt),
            offset: command.output.next,
        };
        let read: ChildCommand = child(context, operation).await?;
        if read.output.is_empty() && read.output.exit.is_none() {
            time::sleep(ATTACH_INTERVAL).await;
        }

        command.output.append(read.output);
    }
    Ok(Json(CommandStatus::new(request, command)))
}

async fn child<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: ChildOperation,
) -> Result<T> {
    ask(context, GuestOperation::Child(operation)).await
}
