use std::{collections::BTreeSet, mem, sync::Arc, time::Duration};

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::StatusCode,
};
use capsid_attempt::local_channel;
use capsid_core::units::{KIB, MIB, bytes_usize};
use capsid_error::{Error, Result};
use capsid_model::{
    CallId, FunctionId, Validate as _,
    function::{
        Answer, AnswersRequest, CancelRequest, KeptPart, Next, Part, PartRequest, Payload, Receipt,
        ReceiveRequest, Report, SendRequest, SleepRequest, Slept, StepName, StreamPage, StreamPart,
        StreamRequest, SubmitRequest, Submitted, Verdict, Written,
    },
};
use capsid_protocol::{GuestAction, GuestResult};
use capsid_runtime::label;
use serde::Deserialize;
use tokio::task;

use crate::{
    FunctionOperation, GuestOperation, GuestReply,
    gateway::{
        Context, MAX_DEFINITION_BYTES, ask,
        request::{Reply, deadline, json_body, long_poll},
    },
};

// The inputs of a batch or one result, in base64 with their IDs.
const MAX_CALLS_BYTES: usize = bytes_usize(2 * MIB - 64 * KIB);

const OUTPUT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NextParameters {
    #[serde(default)]
    holding: BTreeSet<CallId>,

    #[serde(default)]
    wait_ms: u64,
}

// How much the application has written, which says where the output of a call
// starts and ends. The host's copy of it comes later.
async fn output_length(context: &Context) -> Result<u64> {
    let root = context.gateway.root.clone();
    let instance = context.attempt.instance.clone();
    let answer = task::spawn_blocking(move || -> Result<_> {
        Ok(local_channel(&root, &instance)?.request_timeout(
            instance.attempt,
            label::LOGS,
            GuestAction::Logs { offset: u64::MAX },
            OUTPUT_TIMEOUT,
        )?)
    })
    .await??;
    match answer {
        GuestResult::Logs { next, .. } => Ok(next),
        _ => Err(Error::unexpected_reply("the guest agent")),
    }
}

pub(crate) async fn next(State(context): State<Arc<Context>>, body: Body) -> Reply<Next> {
    let request: NextParameters =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a call").await?;
    let deadline = deadline(request.wait_ms);
    let context = &*context;
    let next = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let holding = request.holding.clone();
            async move {
                let operation = FunctionOperation::Next {
                    holding,
                    output_from: output_length(context).await?,
                    wait_ms,
                };
                ask::<Next>(context, GuestOperation::Function(operation)).await
            }
        },
        |next| !matches!(next, Next::Wait),
    )
    .await?;
    Ok(Json(next))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SetupFailure {
    error: String,
}

pub(crate) async fn setup_failed(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Result<StatusCode> {
    let SetupFailure { error } =
        json_body(body, MAX_DEFINITION_BYTES, "invalid setup failure").await?;
    settle(&context, FunctionOperation::SetUpFailed { error }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportBody {
    verdict: Verdict,

    #[serde(default)]
    payload: Payload,
}

pub(crate) async fn report(
    State(context): State<Arc<Context>>,
    Path(call): Path<CallId>,
    body: Body,
) -> Result<StatusCode> {
    let ReportBody { verdict, payload } =
        json_body(body, MAX_CALLS_BYTES, "invalid result of a call").await?;
    payload.validate()?;
    let report = Report {
        call,
        verdict,
        payload,
        output_to: output_length(&context).await?,
    };
    let settled = settle(&context, FunctionOperation::Report(report)).await?;
    let attempt = context.attempt.instance.attempt;
    context.gateway.streams.remove((attempt, call));
    Ok(settled)
}

pub(crate) async fn write_stream(
    State(context): State<Arc<Context>>,
    Path(call): Path<CallId>,
    body: Body,
) -> Reply<Written> {
    let part: StreamPart = json_body(body, MAX_CALLS_BYTES, "invalid part of a stream").await?;
    part.validate()?;
    let key = (context.attempt.instance.attempt, call);
    let deadline = deadline(part.wait_ms);
    let written = context
        .gateway
        .streams
        .write(
            &context.attempt,
            key,
            part.offset,
            &part.data,
            part.ends,
            deadline,
        )
        .await?;
    Ok(Json(written))
}

pub(crate) async fn input_part(
    State(context): State<Arc<Context>>,
    Path((call, index)): Path<(CallId, usize)>,
) -> Reply<Part> {
    let request = PartRequest { call, index };
    Ok(Json(
        function(&context, FunctionOperation::InputPart(request)).await?,
    ))
}

pub(crate) async fn read_step(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
) -> Reply<Option<Payload>> {
    Ok(Json(
        function(&context, FunctionOperation::Step { call, name }).await?,
    ))
}

pub(crate) async fn record_step(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
    body: Body,
) -> Result<StatusCode> {
    let value: Payload = json_body(body, MAX_CALLS_BYTES, "invalid result of a step").await?;
    let operation = FunctionOperation::RecordStep { call, name, value };
    settle(&context, operation).await
}

pub(crate) async fn sleep(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
    body: Body,
) -> Reply<Slept> {
    let request: SleepRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request to sleep").await?;
    let operation = FunctionOperation::Sleep {
        call,
        name,
        request,
    };
    Ok(Json(function(&context, operation).await?))
}

pub(crate) async fn receive(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
    body: Body,
) -> Reply<Receipt> {
    let request: ReceiveRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a message").await?;
    let operation = FunctionOperation::Receive {
        call,
        name,
        request,
    };
    Ok(Json(function(&context, operation).await?))
}

pub(crate) async fn send_message(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Result<StatusCode> {
    let request: SendRequest = json_body(body, MAX_CALLS_BYTES, "invalid message").await?;
    let operation = FunctionOperation::Send {
        function: id,
        request,
    };
    settle(&context, operation).await
}

pub(crate) async fn keep_result_part(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Reply<KeptPart> {
    keep_part(&context, None, body).await
}

pub(crate) async fn keep_input_part(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<KeptPart> {
    keep_part(&context, Some(name), body).await
}

async fn keep_part(context: &Context, name: Option<String>, body: Body) -> Reply<KeptPart> {
    let part: Part = json_body(body, MAX_CALLS_BYTES, "invalid part of a value").await?;
    part.validate()?;
    let operation = FunctionOperation::KeepPart {
        function: name,
        part,
    };
    Ok(Json(function(context, operation).await?))
}

pub(crate) async fn result_part(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<Part> {
    let request: PartRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a part").await?;
    let operation = FunctionOperation::ResultPart {
        function: id,
        request,
    };
    Ok(Json(function(&context, operation).await?))
}

pub(crate) async fn read_stream(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<StreamPage> {
    let request: StreamRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a stream").await?;
    request.validate()?;
    let deadline = deadline(request.wait_ms);
    let context = &*context;
    let page = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = FunctionOperation::Stream {
                function: id,
                request: StreamRequest {
                    wait_ms,
                    ..request.clone()
                },
            };
            ask::<StreamPage>(context, GuestOperation::Function(operation))
        },
        |page| !page.data.is_empty() || page.ended.is_some(),
    )
    .await?;
    Ok(Json(page))
}

pub(crate) async fn submit(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<Submitted> {
    let request: SubmitRequest = json_body(body, MAX_CALLS_BYTES, "invalid calls").await?;
    request.validate()?;
    let operation = FunctionOperation::Submit {
        function: name,
        request,
    };
    Ok(Json(function(&context, operation).await?))
}

pub(crate) async fn answers(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<Vec<Answer>> {
    let mut request: AnswersRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for results").await?;
    let deadline = deadline(request.wait_ms);
    let context = &*context;
    let received = mem::take(&mut request.received);
    if !received.is_empty() {
        let operation = FunctionOperation::Answers {
            function: id,
            request: AnswersRequest {
                received,
                ..AnswersRequest::default()
            },
        };
        ask::<Vec<Answer>>(context, GuestOperation::Function(operation)).await?;
    }

    if request.calls.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let answers = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = FunctionOperation::Answers {
                function: id,
                request: AnswersRequest {
                    wait_ms,
                    ..request.clone()
                },
            };
            ask::<Vec<Answer>>(context, GuestOperation::Function(operation))
        },
        |answers| !answers.is_empty(),
    )
    .await?;
    Ok(Json(answers))
}

pub(crate) async fn cancel(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Result<StatusCode> {
    let request: CancelRequest = json_body(
        body,
        MAX_DEFINITION_BYTES,
        "invalid request to cancel calls",
    )
    .await?;
    let operation = FunctionOperation::Cancel {
        function: id,
        request,
    };
    settle(&context, operation).await
}

async fn function<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: FunctionOperation,
) -> Result<T> {
    ask(context, GuestOperation::Function(operation)).await
}

// An operation that has no answer.
async fn settle(context: &Context, operation: FunctionOperation) -> Result<StatusCode> {
    ask::<()>(context, GuestOperation::Function(operation)).await?;
    Ok(StatusCode::NO_CONTENT)
}
