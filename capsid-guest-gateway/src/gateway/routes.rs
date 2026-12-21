use std::{collections::BTreeSet, future::Future, io::Write, mem, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::{self, Body},
    extract::{Path, Query, Request, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    middleware,
    response::Response,
    routing::{any, get, post, put},
};
use capsid_attempt::local_channel;
use capsid_authority::MAX_READ_WAIT;
use capsid_core::{files, millis};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    AttemptId, CallId, ChildBudget, CustomObjectId, EgressPolicy, FunctionId, InstanceId, Name,
    NodeId, RequestId, Resources, Validate, ca,
    event::{Page as EventPage, Query as EventQuery},
    function::{
        Answer, AnswersRequest, CancelRequest, KeptPart, Next, Part, PartRequest, Payload, Receipt,
        ReceiveRequest, Report, SendRequest, SleepRequest, Slept, StepName, StreamPage, StreamPart,
        StreamRequest, SubmitRequest, Submitted, Verdict, Written,
    },
    kind::{
        CustomObject, MAX_WORK_WAIT_MS, OWNER_HEADER, PutFinalizer, PutStatus, Work, WorkClaim,
    },
    kms,
    ledger::{Access, Binding, Writer},
    logs::LogStream,
    private_network::ServiceView,
    run::MAX_RESULT_BYTES,
    script::{
        Claimed, CronClaim, EventClaim, EventLease, HostView, LoadedVersion, MeterReport,
        SCRIPT_HEADER, Validation,
    },
    workload::{
        Handover, REPLICA_ENVIRONMENT, REPLICA_ORDINAL_ENVIRONMENT, Spec, WORKLOAD_ENVIRONMENT,
    },
};
use capsid_protocol::{
    ContentDigest, GuestAction, GuestResult,
    guest::{
        API_PATH, DURABLES_PATH, PATH_PREFIX, REQUEST_HEADER, SELF_STOP_PATH, STORAGE_ALARM_PATH,
        STORAGE_ALARMS_PATH, STORAGE_COMMITS_PATH, STORAGE_DATABASE_PATH,
        STORAGE_OBJECT_STATES_PATH, STORAGE_OBJECTS_PATH, STORAGE_SEAT_PATH,
    },
    identity::{
        CERTIFICATE_PATH, Certificate, CertificateRequest, IssueRequest, Issued, TOKEN_PATH, Token,
        TokenRequest,
    },
    secrets::{
        self, CredentialValues, CredentialsRequest, SecretValues, SecretsRequest, credentials,
    },
};
use capsid_runtime::label;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::{
    task,
    time::{self, Instant},
};

use crate::{
    Broker, CaOperation, ChildOperation, FunctionOperation, GuestOperation, GuestReply,
    KindOperation, MAX_DECISION_WAIT, ScriptOperation,
    children::{Child, ChildCommand, ChildLogs},
    gateway::{
        ATTACH_INTERVAL, Context, MAX_COMMAND_BYTES, MAX_DEFINITION_BYTES, UNKNOWN_ENDPOINT, api,
        authority, buckets, durables, s3, storage,
    },
    ledgers::{
        AppendQuery, ClaimQuery, EpochQuery, Ledger, ReadQuery, TailQuery, TrimQuery,
        snapshot_index, snapshot_objects,
    },
};

const OUTPUT_TIMEOUT: Duration = Duration::from_secs(5);

// The inputs of a batch or one result, in base64 with their IDs.
const MAX_CALLS_BYTES: usize = 2 * 1024 * 1024 - 64 * 1024;

// The largest status, with room for the rest of its request.
const MAX_STATUS_REQUEST_BYTES: usize = 2 * MAX_COMMAND_BYTES;

pub(crate) type Parameters<T> = Result<Query<T>, QueryRejection>;

type Reply<T> = Result<Json<T>, Error>;

#[derive(Deserialize)]
struct Wait {
    wait_ms: Option<u64>,
}

#[derive(Deserialize)]
struct LogParameters {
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
struct CommandParameters {
    #[serde(default)]
    replica: u16,
    attempt: Option<AttemptId>,
    wait_ms: Option<u64>,
}

#[derive(Serialize)]
struct CommandStatus {
    request: RequestId,

    #[serde(flatten)]
    command: ChildCommand,
}

pub(crate) fn router(context: Arc<Context>) -> Router {
    let routes = Router::new()
        .route("/self", get(identity))
        .route(SELF_STOP_PATH, post(answer_stop))
        .route(TOKEN_PATH, post(token))
        .route(CERTIFICATE_PATH, post(certificate))
        .route(secrets::PATH, post(bound_secrets))
        .route(credentials::PATH, post(issued_credentials))
        .route("/result", post(result))
        .route("/brokers", get(brokers))
        .route("/events", get(events))
        .route("/services/{name}", get(service))
        .route("/scripts", get(scripts))
        .route("/script-versions/{version}", get(script_version))
        .route(
            "/script-versions/{version}/validated",
            post(script_validated),
        )
        .route("/scripts/{name}/crons", post(script_cron))
        .route("/scripts/{name}/events", post(script_events))
        .route("/kinds/{kind}/work", post(kind_work))
        .route("/kinds/{kind}/objects/{object}/status", post(object_status))
        .route(
            "/kinds/{kind}/objects/{object}/finalizer",
            post(object_finalizer),
        )
        .route("/script-meters", post(script_meters))
        .route(&format!("{API_PATH}/{{*path}}"), any(api::forward))
        .route(STORAGE_COMMITS_PATH, post(storage::commit))
        .route(STORAGE_ALARMS_PATH, get(storage::alarms))
        .route(STORAGE_SEAT_PATH, get(storage::seat))
        .route(STORAGE_DATABASE_PATH, get(storage::database))
        .route(
            STORAGE_ALARM_PATH,
            put(storage::note_alarm).post(storage::deliver_alarm),
        )
        .route(
            &format!("{STORAGE_OBJECTS_PATH}/{{class}}/{{key}}"),
            get(storage::object),
        )
        .route(
            &format!("{STORAGE_OBJECT_STATES_PATH}/{{class}}/{{key}}"),
            get(storage::object_state),
        )
        .route(
            &format!("{DURABLES_PATH}/{{class}}/{{key}}"),
            any(durables::call),
        )
        // A wildcard matches no empty path, and a call of a named method is
        // to `/`.
        .route(
            &format!("{DURABLES_PATH}/{{class}}/{{key}}/"),
            any(durables::call),
        )
        .route(
            &format!("{DURABLES_PATH}/{{class}}/{{key}}/{{*path}}"),
            any(durables::call_path),
        )
        .route("/calls/next", post(next_call))
        .route("/calls/setup-failed", post(setup_failed))
        .route("/calls/{call}", post(report_call))
        .route("/calls/{call}/stream", post(write_stream))
        .route("/calls/{call}/input/{index}", get(input_part))
        .route(
            "/calls/{call}/steps/{name}",
            get(read_step).put(record_step),
        )
        .route("/calls/{call}/sleeps/{name}", post(sleep))
        .route("/calls/{call}/messages/{name}", post(receive))
        .route("/call-parts", post(keep_result_part))
        .route("/functions/{function}/calls", post(submit_calls))
        .route("/functions/{function}/answers", post(call_answers))
        .route("/functions/{function}/stream", post(read_stream))
        .route("/functions/{function}/parts", post(keep_input_part))
        .route("/functions/{function}/result", post(result_part))
        .route("/functions/{function}/cancel", post(cancel_calls))
        .route("/functions/{function}/messages", post(send_message))
        .route("/buckets", get(buckets::list_bound))
        .route(
            "/buckets/{bucket}/objects",
            get(buckets::get_object)
                .put(buckets::put_object)
                .delete(buckets::delete_object),
        )
        .route("/buckets/{bucket}/head", get(buckets::head_object))
        .route("/buckets/{bucket}/copy", post(buckets::copy_object))
        .route("/buckets/{bucket}/list", get(buckets::list_objects))
        .route("/kms/{name}", post(kms_operation))
        .route("/ca/{name}/issue", post(ca_issue))
        .route("/ca/{name}/bundle", get(ca_bundle))
        .route("/ca/{name}/sign-host", post(ca_sign_host))
        .route("/ledgers", get(ledgers))
        .route("/ledgers/{name}/entries", post(append).get(read))
        .route("/ledgers/{name}/tail", get(tail))
        .route("/ledgers/{name}/claim", post(claim))
        .route("/ledgers/{name}/release", post(release))
        .route("/ledgers/{name}/trim", post(trim))
        .route("/ledgers/{name}/snapshots", get(snapshots))
        .route(
            "/ledgers/{name}/snapshots/{index}",
            put(put_snapshot).get(get_snapshot),
        )
        .route("/children", get(list_children).post(spawn_child))
        .route("/children/{name}", get(inspect_child).delete(remove_child))
        .route("/children/{name}/logs", get(child_logs))
        .route("/children/{name}/result", get(child_result))
        .route("/children/{name}/exec", post(exec))
        .route("/children/{name}/exec/{request}", get(exec_status));
    Router::new()
        .nest(PATH_PREFIX, routes)
        // Every other path is the S3 form: no bucket is named `v1`.
        .fallback(s3::serve)
        .method_not_allowed_fallback(unknown)
        .layer(middleware::from_fn_with_state(Arc::clone(&context), acting))
        .with_state(context)
}

// Notes the script that a script host's request acts for, which the guest
// authority checks the request against.
async fn acting(
    State(context): State<Arc<Context>>,
    request: Request,
    next: middleware::Next,
) -> Response {
    if context.attempt.instance.script_host
        && let Some(script) = request
            .headers()
            .get(SCRIPT_HEADER)
            .and_then(|value| value.to_str().ok())
    {
        let _ = context.script.set(script.to_owned());
    }
    next.run(request).await
}

async fn unknown() -> Error {
    Error::not_found(UNKNOWN_ENDPOINT)
}

#[derive(Serialize)]
struct LedgerBinding {
    name: String,
    access: Access,
}

#[derive(Serialize)]
struct Identity {
    instance: InstanceId,
    attempt: AttemptId,
    name: String,
    workload: Option<String>,
    replica: Option<String>,
    ordinal: Option<u16>,
    node: NodeId,
    resources: Resources,
    egress: EgressPolicy,
    ledgers: Vec<LedgerBinding>,
    children: Option<ChildBudget>,
}

async fn answer_stop(State(context): State<Arc<Context>>) -> Result<Json<Handover>> {
    Ok(Json(
        ask::<Handover>(&context, GuestOperation::AnswerStop).await?,
    ))
}

async fn identity(State(context): State<Arc<Context>>) -> Json<Identity> {
    let instance = &context.attempt.instance;
    let environment = &instance.spec.environment;
    Json(Identity {
        instance: instance.id,
        attempt: instance.attempt,
        name: instance.spec.name.as_str().to_owned(),
        workload: environment.get(WORKLOAD_ENVIRONMENT).cloned(),
        replica: environment.get(REPLICA_ENVIRONMENT).cloned(),
        ordinal: environment
            .get(REPLICA_ORDINAL_ENVIRONMENT)
            .and_then(|ordinal| ordinal.parse::<u16>().ok()),
        node: instance.worker,
        resources: instance.spec.resources.clone(),
        egress: instance.spec.egress,
        ledgers: bindings(&context),
        children: instance.spec.children.clone(),
    })
}

#[derive(Serialize)]
struct Posted {
    size_bytes: usize,

    digest: ContentDigest,
}

// The last result an attempt posts is the one its caller reads.
async fn result(State(context): State<Arc<Context>>, body: Body) -> Reply<Posted> {
    let bytes = body::to_bytes(body, MAX_RESULT_BYTES).await.map_err(|_| {
        Error::invalid("a result holds at most 1 MiB; put larger output in a volume or a ledger")
    })?;
    let path = context
        .gateway
        .root
        .attempt(context.attempt.instance.attempt)
        .result();
    let posted = Posted {
        size_bytes: bytes.len(),
        digest: ContentDigest::of(&bytes),
    };
    task::spawn_blocking(move || files::atomic_write(&path, |file| file.write_all(&bytes)))
        .await??;
    Ok(Json(posted))
}

async fn token(
    State(context): State<Arc<Context>>,
    Json(request): Json<TokenRequest>,
) -> Reply<Token> {
    Ok(Json(ask(&context, GuestOperation::Token(request)).await?))
}

// The name of a bound resource in a path; one that can't parse isn't bound.
fn bound_name(name: &str, what: &str) -> Result<Name> {
    name.parse()
        .map_err(|error| Error::not_found(format!("no {what} is named {name}")).with_source(error))
}

async fn ca_issue(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Json(request): Json<IssueRequest>,
) -> Reply<Issued> {
    let operation = GuestOperation::Ca {
        name: bound_name(&name, "certificate authority")?,
        operation: CaOperation::Issue(request),
    };
    Ok(Json(ask(&context, operation).await?))
}

async fn ca_sign_host(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Json(request): Json<ca::SignRequest>,
) -> Reply<ca::Signed> {
    let operation = GuestOperation::Ca {
        name: bound_name(&name, "certificate authority")?,
        operation: CaOperation::SignHost(request),
    };
    Ok(Json(ask(&context, operation).await?))
}

async fn ca_bundle(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
) -> Reply<ca::Bundle> {
    let operation = GuestOperation::Ca {
        name: bound_name(&name, "certificate authority")?,
        operation: CaOperation::Bundle,
    };
    Ok(Json(ask(&context, operation).await?))
}

async fn kms_operation(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    Json(operation): Json<kms::Operation>,
) -> Reply<kms::Answer> {
    let name = bound_name(&name, "KMS key")?;
    Ok(Json(
        ask(&context, GuestOperation::Kms { name, operation }).await?,
    ))
}

async fn certificate(
    State(context): State<Arc<Context>>,
    Json(request): Json<CertificateRequest>,
) -> Reply<Certificate> {
    Ok(Json(
        ask(&context, GuestOperation::Certificate(request)).await?,
    ))
}

async fn bound_secrets(
    State(context): State<Arc<Context>>,
    Json(request): Json<SecretsRequest>,
) -> Reply<SecretValues> {
    Ok(Json(ask(&context, GuestOperation::Secrets(request)).await?))
}

async fn issued_credentials(
    State(context): State<Arc<Context>>,
    Json(request): Json<CredentialsRequest>,
) -> Reply<CredentialValues> {
    Ok(Json(
        ask(&context, GuestOperation::Credentials(request)).await?,
    ))
}

async fn brokers(State(context): State<Arc<Context>>) -> Reply<Vec<Broker>> {
    Ok(Json(ask(&context, GuestOperation::Brokers).await?))
}

// The project's events the spec lets the guest read. One decision waits for
// a commit at most `MAX_DECISION_WAIT`, so a longer `wait_ms` loops.
async fn events(
    State(context): State<Arc<Context>>,
    query: Parameters<EventQuery>,
) -> Reply<EventPage> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms, Duration::ZERO);
    let context = &*context;
    let page = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = GuestOperation::Events(EventQuery {
                wait_ms: Some(wait_ms),
                ..query.clone()
            });
            ask::<EventPage>(context, operation)
        },
        |page| !page.events.is_empty(),
    )
    .await?;
    Ok(Json(page))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ServiceParameters {
    after: Option<String>,
    wait_ms: Option<u64>,
}

// A private service the attachment allows, waiting while its version is
// still `after`.
async fn service(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ServiceParameters>,
) -> Reply<ServiceView> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms, Duration::ZERO);
    let context = &*context;
    let view = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = GuestOperation::Service {
                name: name.clone(),
                after: query.after.clone(),
                wait_ms,
            };
            ask::<ServiceView>(context, operation)
        },
        |view| query.after.as_ref() != Some(&view.version),
    )
    .await?;
    Ok(Json(view))
}

async fn scripts(State(context): State<Arc<Context>>) -> Reply<HostView> {
    Ok(Json(script(&context, ScriptOperation::List).await?))
}

async fn script_version(
    State(context): State<Arc<Context>>,
    Path(version): Path<ContentDigest>,
) -> Reply<LoadedVersion> {
    Ok(Json(
        script(&context, ScriptOperation::Load { version }).await?,
    ))
}

async fn script_validated(
    State(context): State<Arc<Context>>,
    Path(version): Path<ContentDigest>,
    body: Body,
) -> Result<StatusCode> {
    let validation: Validation =
        json_body(body, MAX_COMMAND_BYTES, "invalid script validation").await?;
    let operation = ScriptOperation::Validated {
        version,
        validation,
    };
    script::<()>(&context, operation).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn script_cron(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<Claimed> {
    let claim: CronClaim = json_body(body, MAX_COMMAND_BYTES, "invalid cron claim").await?;
    let operation = ScriptOperation::Claim {
        script: name,
        claim,
    };
    Ok(Json(script(&context, operation).await?))
}

async fn script_events(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<EventLease> {
    let claim: EventClaim = json_body(body, MAX_COMMAND_BYTES, "invalid event claim").await?;
    let operation = ScriptOperation::Events {
        script: name,
        claim,
    };
    Ok(Json(script(&context, operation).await?))
}

// The objects of a kind that the caller reconciles, waiting while none
// changed: a script host names the script it acts for, and any other sandbox
// acts for its workload.
async fn kind_work(
    State(context): State<Arc<Context>>,
    Path(kind): Path<String>,
    body: Body,
) -> Reply<Work> {
    let claim: WorkClaim = json_body(body, MAX_COMMAND_BYTES, "invalid work claim").await?;
    let deadline = deadline(Some(claim.wait_ms.min(MAX_WORK_WAIT_MS)), Duration::ZERO);
    let context = &*context;
    let work = long_poll(
        deadline,
        Duration::ZERO,
        |wait_ms| {
            let operation = KindOperation::Work {
                kind: kind.clone(),
                claim: WorkClaim {
                    wait_ms,
                    ..claim.clone()
                },
            };
            ask::<Work>(context, GuestOperation::Kind(operation))
        },
        |work| !work.held || !work.objects.is_empty() || work.more,
    )
    .await?;
    Ok(Json(work))
}

async fn object_status(
    State(context): State<Arc<Context>>,
    Path((kind, object)): Path<(String, CustomObjectId)>,
    body: Body,
) -> Reply<CustomObject> {
    let status: PutStatus = json_body(body, MAX_STATUS_REQUEST_BYTES, "invalid status").await?;
    let operation = KindOperation::Status {
        kind,
        object,
        status,
    };
    Ok(Json(ask(&context, GuestOperation::Kind(operation)).await?))
}

async fn object_finalizer(
    State(context): State<Arc<Context>>,
    Path((kind, object)): Path<(String, CustomObjectId)>,
    body: Body,
) -> Reply<CustomObject> {
    let finalizer: PutFinalizer = json_body(body, MAX_COMMAND_BYTES, "invalid finalizer").await?;
    let operation = KindOperation::Finalizer {
        kind,
        object,
        finalizer,
    };
    Ok(Json(ask(&context, GuestOperation::Kind(operation)).await?))
}

async fn script_meters(State(context): State<Arc<Context>>, body: Body) -> Result<StatusCode> {
    let report: MeterReport =
        json_body(body, MAX_COMMAND_BYTES, "invalid script meter report").await?;
    report.validate()?;
    script::<()>(&context, ScriptOperation::Meters { report }).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn script<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: ScriptOperation,
) -> Result<T> {
    ask(context, GuestOperation::Script(operation)).await
}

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
        GuestResult::Logs { next_offset, .. } => Ok(next_offset),
        _ => Err(Error::internal("unexpected log response")),
    }
}

async fn next_call(State(context): State<Arc<Context>>, body: Body) -> Reply<Next> {
    let request: NextParameters =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a call").await?;
    let deadline = deadline(Some(request.wait_ms), Duration::ZERO);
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

async fn setup_failed(State(context): State<Arc<Context>>, body: Body) -> Reply<()> {
    let SetupFailure { error } =
        json_body(body, MAX_DEFINITION_BYTES, "invalid setup failure").await?;
    function(&context, FunctionOperation::SetUpFailed { error }).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportBody {
    verdict: Verdict,

    #[serde(default)]
    payload: Payload,
}

async fn report_call(
    State(context): State<Arc<Context>>,
    Path(call): Path<CallId>,
    body: Body,
) -> Reply<()> {
    let ReportBody { verdict, payload } =
        json_body(body, MAX_CALLS_BYTES, "invalid result of a call").await?;
    payload.validate()?;
    let report = Report {
        call,
        verdict,
        payload,
        output_to: output_length(&context).await?,
    };
    let reply = function(&context, FunctionOperation::Report(report)).await?;
    let attempt = context.attempt.instance.attempt;
    context.gateway.streams.remove((attempt, call));
    Ok(reply)
}

async fn write_stream(
    State(context): State<Arc<Context>>,
    Path(call): Path<CallId>,
    body: Body,
) -> Reply<Written> {
    let part: StreamPart = json_body(body, MAX_CALLS_BYTES, "invalid part of a stream").await?;
    part.validate()?;
    let key = (context.attempt.instance.attempt, call);
    let deadline = deadline(Some(part.wait_ms), Duration::ZERO);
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

async fn input_part(
    State(context): State<Arc<Context>>,
    Path((call, index)): Path<(CallId, usize)>,
) -> Reply<Part> {
    let request = PartRequest { call, index };
    function(&context, FunctionOperation::InputPart(request)).await
}

async fn read_step(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
) -> Reply<Option<Payload>> {
    function(&context, FunctionOperation::Step { call, name }).await
}

async fn record_step(
    State(context): State<Arc<Context>>,
    Path((call, name)): Path<(CallId, StepName)>,
    body: Body,
) -> Reply<()> {
    let value: Payload = json_body(body, MAX_CALLS_BYTES, "invalid result of a step").await?;
    function(
        &context,
        FunctionOperation::RecordStep { call, name, value },
    )
    .await
}

async fn sleep(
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
    function(&context, operation).await
}

async fn receive(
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
    function(&context, operation).await
}

async fn send_message(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<()> {
    let request: SendRequest = json_body(body, MAX_CALLS_BYTES, "invalid message").await?;
    let operation = FunctionOperation::Send {
        function: id,
        request,
    };
    function(&context, operation).await
}

async fn keep_result_part(State(context): State<Arc<Context>>, body: Body) -> Reply<KeptPart> {
    keep_part(&context, None, body).await
}

async fn keep_input_part(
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
    function(context, operation).await
}

async fn result_part(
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
    function(&context, operation).await
}

async fn read_stream(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<StreamPage> {
    let request: StreamRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for a stream").await?;
    request.validate()?;
    let deadline = deadline(Some(request.wait_ms), Duration::ZERO);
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

async fn submit_calls(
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
    function(&context, operation).await
}

async fn call_answers(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<Vec<Answer>> {
    let mut request: AnswersRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for results").await?;
    let deadline = deadline(Some(request.wait_ms), Duration::ZERO);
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

async fn cancel_calls(
    State(context): State<Arc<Context>>,
    Path(id): Path<FunctionId>,
    body: Body,
) -> Reply<()> {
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
    function(&context, operation).await
}

async fn function<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: FunctionOperation,
) -> Reply<T> {
    Ok(Json(
        ask(context, GuestOperation::Function(operation)).await?,
    ))
}

async fn ledgers(State(context): State<Arc<Context>>) -> Json<Vec<LedgerBinding>> {
    Json(bindings(&context))
}

async fn list_children(State(context): State<Arc<Context>>) -> Reply<Vec<Child>> {
    Ok(Json(child(&context, ChildOperation::List).await?))
}

async fn spawn_child(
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

async fn inspect_child(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<Wait>,
) -> Reply<Child> {
    let deadline = deadline(parameters(query)?.wait_ms, Duration::ZERO);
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

async fn remove_child(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply<Child> {
    let request = request_id(&headers)?;
    described(&context, ChildOperation::Remove { request, name })
        .await
        .map(Json)
}

async fn child_logs(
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
    let deadline = deadline(query.wait_ms, Duration::ZERO);
    let (context, operation) = (&*context, &operation);
    let logs = move |_| child::<ChildLogs>(context, operation.clone());
    long_poll(deadline, ATTACH_INTERVAL, logs, |logs| {
        !logs.text.is_empty()
    })
    .await
    .map(Json)
}

#[derive(Deserialize)]
struct ResultParameters {
    #[serde(default)]
    replica: u16,
    attempt: Option<AttemptId>,
    #[serde(default)]
    offset: u64,
}

// One chunk of a child's posted result; a caller reads on from `offset`
// until it has `size` bytes.
async fn child_result(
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

async fn exec(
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

    let deadline = deadline(wait_ms, MAX_READ_WAIT);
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

async fn exec_status(
    State(context): State<Arc<Context>>,
    Path((name, request)): Path<(String, RequestId)>,
    query: Parameters<CommandParameters>,
) -> Reply<CommandStatus> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms, Duration::ZERO);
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

// The ledger a sandbox binds as `name`, or the script a script host's
// request acts for, if the binding gives `access`.
async fn ledger(context: &Context, name: &str, access: Access) -> Result<Ledger> {
    let binding = match context.script.get() {
        Some(_) => {
            let operation = GuestOperation::ScriptLedger {
                name: name.to_owned(),
            };
            ask::<Binding>(context, operation).await?
        }
        None => binding(context, name)?.clone(),
    };
    if access == Access::Append && binding.access != Access::Append {
        return Err(Error::denied("the ledger is bound read-only"));
    }

    let instance = &context.attempt.instance;
    Ok(Ledger {
        calls: Arc::clone(&context.gateway.ledgers),
        ledger: binding
            .ledger
            .ok_or_else(|| Error::internal("ledger binding was not pinned"))?,
        writer: Writer::Attempt {
            instance: instance.id,
            attempt: instance.attempt,
        },
    })
}

async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<AppendQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let request = request_id(&headers)?;
    Ok(ledger
        .append(request, parameters(query)?, &headers, body)
        .await)
}

async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ReadQuery>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .read(parameters(query)?)
        .await)
}

async fn tail(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<TailQuery>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .tail(parameters(query)?)
        .await)
}

async fn claim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ClaimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger
        .claim(request_id(&headers)?, parameters(query)?)
        .await)
}

async fn release(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger
        .release(request_id(&headers)?, parameters(query)?)
        .await)
}

async fn trim(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<TrimQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    Ok(ledger.trim(request_id(&headers)?, parameters(query)?).await)
}

async fn put_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, u64)>,
    query: Parameters<EpochQuery>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response> {
    let ledger = ledger(&context, &name, Access::Append).await?;
    let (body, objects) = snapshot_objects(&headers, body).await?;
    let kept = objects.is_some();
    if let Some(objects) = objects {
        let operation = GuestOperation::KeepSnapshotObjects {
            ledger: ledger.ledger,
            index,
            objects,
        };
        let () = authority(&context, operation).await?.try_into()?;
    }

    Ok(ledger
        .put_snapshot(request_id(&headers)?, index, parameters(query)?, kept, body)
        .await)
}

async fn snapshots(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
) -> Result<Response> {
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .snapshots()
        .await)
}

async fn get_snapshot(
    State(context): State<Arc<Context>>,
    Path((name, index)): Path<(String, String)>,
) -> Result<Response> {
    let index = snapshot_index(&index)?;
    Ok(ledger(&context, &name, Access::Read)
        .await?
        .get_snapshot(index)
        .await)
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

// Asks until `done` holds or the deadline passes, answering with the last
// value. An ask the authority decides may wait there for the time left, at
// most `MAX_DECISION_WAIT`; one that answers at once pauses between asks.
async fn long_poll<T, F>(
    deadline: Instant,
    pause: Duration,
    mut ask: impl FnMut(u64) -> F,
    done: impl Fn(&T) -> bool,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let value = ask(millis(remaining.min(MAX_DECISION_WAIT))).await?;
        if done(&value) || Instant::now() >= deadline {
            return Ok(value);
        }

        if !pause.is_zero() {
            time::sleep(pause).await;
        }
    }
}

pub(crate) fn parameters<T>(query: Parameters<T>) -> Result<T> {
    query
        .map(|Query(value)| value)
        .map_err(|rejection| Error::invalid("invalid query").with_source(rejection))
}

fn deadline(wait_ms: Option<u64>, default: Duration) -> Instant {
    Instant::now()
        + wait_ms
            .map_or(default, Duration::from_millis)
            .min(MAX_READ_WAIT)
}

fn bindings(context: &Context) -> Vec<LedgerBinding> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .map(|binding| LedgerBinding {
            name: binding.name.as_str().to_owned(),
            access: binding.access,
        })
        .collect()
}

// The authority's answer to an operation, as the kind of reply it gives.
async fn ask<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    operation: GuestOperation,
) -> Result<T> {
    authority(context, operation).await?.try_into()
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

fn request_id(headers: &HeaderMap) -> Result<RequestId> {
    Ok(net::header(headers, REQUEST_HEADER, "request ID")?.unwrap_or_else(RequestId::new))
}

pub(crate) async fn json_body<T: DeserializeOwned>(
    body: Body,
    limit: usize,
    invalid: &str,
) -> Result<T> {
    let body = body::to_bytes(body, limit)
        .await
        .map_err(|_| Error::invalid("request body exceeds its size limit"))?;
    serde_json::from_slice(&body)
        .map_err(|error| Error::invalid(invalid.to_owned()).with_source(error))
}

fn binding<'a>(context: &'a Context, name: &str) -> Result<&'a Binding> {
    context
        .attempt
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::not_found("this sandbox binds no such ledger"))
}
