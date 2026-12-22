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
use capsid_host::net;
use capsid_model::{AttemptId, RequestId, kind::OWNER_HEADER, logs::LogStream, workload::Spec};
use capsid_protocol::GuestResult;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::{
    ChildOperation, GuestOperation, GuestReply,
    children::{Child, ChildCommand, ChildLogs},
    gateway::{
        ATTACH_INTERVAL, Context, MAX_COMMAND_BYTES, MAX_DEFINITION_BYTES, ask,
        request::{Parameters, Reply, deadline, json_body, long_poll, parameters, request_id},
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

    wait_ms: Option<u64>,
}

#[derive(Serialize)]
pub(crate) struct CommandStatus {
    request: RequestId,

    #[serde(flatten)]
    command: ChildCommand,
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
    described(&context, operation).await.map(Json)
}

pub(crate) async fn inspect(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<Wait>,
) -> Reply<Child> {
    let deadline = deadline(parameters(query)?.wait_ms.unwrap_or(0));
    let context = &*context;
    long_poll(
        deadline,
        ATTACH_INTERVAL,
        move |_| described(context, ChildOperation::Inspect { name: name.clone() }),
        Child::finished,
    )
    .await
    .map(Json)
}

pub(crate) async fn remove(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply<Child> {
    let request = request_id(&headers)?;
    described(&context, ChildOperation::Remove { request, name })
        .await
        .map(Json)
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
    let (context, operation) = (&*context, &operation);
    let logs = move |_| child::<ChildLogs>(context, operation.clone());
    long_poll(deadline, ATTACH_INTERVAL, logs, |logs| {
        !logs.text.is_empty()
    })
    .await
    .map(Json)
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

    let deadline = deadline(wait_ms.unwrap_or(millis(READ_WAIT_TIMEOUT)));
    let started = command_state(
        &context,
        ChildOperation::Exec {
            name: name.clone(),
            replica: command.replica,
            attempt: None,
            request,
            argv: Some(command.argv),
        },
    )
    .await?;
    command_result(&context, &name, command.replica, request, started, deadline).await
}

pub(crate) async fn exec_status(
    State(context): State<Arc<Context>>,
    Path((name, request)): Path<(String, RequestId)>,
    query: Parameters<CommandParameters>,
) -> Reply<CommandStatus> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms.unwrap_or(0));
    let status = command_state(
        &context,
        ChildOperation::Exec {
            name: name.clone(),
            replica: query.replica,
            attempt: query.attempt,
            request,
            argv: None,
        },
    )
    .await?;
    command_result(&context, &name, query.replica, request, status, deadline).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Command {
    argv: Vec<String>,

    #[serde(default)]
    replica: u16,
}

async fn command_result(
    context: &Context,
    name: &str,
    replica: u16,
    request: RequestId,
    first: ChildCommand,
    deadline: Instant,
) -> Reply<CommandStatus> {
    let attempt = first.attempt();
    let mut first = Some(first);
    let command = long_poll(
        deadline,
        ATTACH_INTERVAL,
        move |_| {
            let known = first.take();
            async move {
                if let Some(command) = known {
                    Ok(command)
                } else {
                    let operation = ChildOperation::Exec {
                        name: name.to_owned(),
                        replica,
                        attempt: Some(attempt),
                        request,
                        argv: None,
                    };
                    command_state(context, operation).await
                }
            }
        },
        |command| !matches!(command, ChildCommand::Running { .. }),
    )
    .await?;
    Ok(Json(CommandStatus { request, command }))
}

async fn child<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: ChildOperation,
) -> Result<T> {
    ask(context, GuestOperation::Child(operation)).await
}

async fn described(context: &Context, operation: ChildOperation) -> Result<Child> {
    child(context, operation).await
}

async fn command_state(context: &Context, operation: ChildOperation) -> Result<ChildCommand> {
    child(context, operation).await
}
