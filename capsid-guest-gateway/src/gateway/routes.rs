use std::{future::Future, io::Write, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use capsid_authority::MAX_READ_WAIT;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, ChildBudget, EgressPolicy, InstanceId, LeaseToken, NodeId, RequestId, Resources,
    Validate,
    event::{Page as EventPage, Query as EventQuery},
    ledger::{
        Access, AppendRequest, Binding, Lease, LeaseRequest, LedgerOperation, LedgerReply,
        MAX_ENTRY_BYTES, MAX_READ_ENTRIES, MAX_SNAPSHOT_BYTES, Page, Query as LedgerQuery,
        SnapshotRequest,
    },
    logs::LogStream,
    private_network::ServiceView,
    run::MAX_RESULT_BYTES,
    script::{Claimed, CronClaim, HostView, LoadedVersion, MeterReport, Validation},
    workload::{REPLICA_ENVIRONMENT, REPLICA_ORDINAL_ENVIRONMENT, Spec, WORKLOAD_ENVIRONMENT},
};
use capsid_protocol::{
    ContentDigest,
    guest::{LEASE_HEADER, PATH_PREFIX, REQUEST_HEADER},
    identity::{
        CERTIFICATE_PATH, Certificate, CertificateRequest, TOKEN_PATH, Token, TokenRequest,
    },
    secrets::{
        self, CredentialValues, CredentialsRequest, SecretValues, SecretsRequest, credentials,
    },
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::time::Instant;

use crate::{
    Broker, Child, ChildCommand, ChildLogs, ChildOperation, GuestOperation, GuestReply,
    MAX_DECISION_WAIT, ScriptOperation,
    gateway::{
        ATTACH_INTERVAL, Context, MAX_COMMAND_BYTES, MAX_DEFINITION_BYTES, UNKNOWN_ENDPOINT,
        authority,
    },
};

const DEFAULT_LEASE_TTL_MS: u64 = 30_000;

type Parameters<T> = Result<Query<T>, QueryRejection>;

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

#[derive(Deserialize)]
struct AppendParameters {
    expect_next: Option<u64>,
}

#[derive(Deserialize)]
struct SnapshotParameters {
    index: Option<u64>,
}

#[derive(Deserialize)]
struct LeaseParameters {
    ttl_ms: Option<u64>,
    #[serde(default)]
    release: bool,
}

#[derive(Deserialize)]
struct ReadParameters {
    from: Option<u64>,
    limit: Option<usize>,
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
        .route("/script-meters", post(script_meters))
        .route("/ledgers", get(ledgers))
        .route("/ledgers/{name}/entries", post(append).get(read))
        .route("/ledgers/{name}/snapshot", post(snapshot))
        .route("/ledgers/{name}/lease", post(lease))
        .route("/children", get(list_children).post(spawn_child))
        .route("/children/{name}", get(inspect_child).delete(remove_child))
        .route("/children/{name}/logs", get(child_logs))
        .route("/children/{name}/result", get(child_result))
        .route("/children/{name}/exec", post(exec))
        .route("/children/{name}/exec/{request}", get(exec_status));
    Router::new()
        .nest(PATH_PREFIX, routes)
        .fallback(unknown)
        .method_not_allowed_fallback(unknown)
        .with_state(context)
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
    node: Option<NodeId>,
    resources: Resources,
    egress: EgressPolicy,
    ledgers: Vec<LedgerBinding>,
    children: Option<ChildBudget>,
}

async fn identity(State(context): State<Arc<Context>>) -> Json<Identity> {
    let instance = &context.instance;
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
    let bytes = axum::body::to_bytes(body, MAX_RESULT_BYTES)
        .await
        .map_err(|_| {
            Error::invalid(
                "a result holds at most 1 MiB; put larger output in a volume or a ledger",
            )
        })?;
    let path = context.root.attempt(context.instance.attempt).result();
    let posted = Posted {
        size_bytes: bytes.len(),
        digest: ContentDigest::of(&bytes),
    };
    tokio::task::spawn_blocking(move || files::atomic_write(&path, |file| file.write_all(&bytes)))
        .await??;
    Ok(Json(posted))
}

async fn token(
    State(context): State<Arc<Context>>,
    Json(request): Json<TokenRequest>,
) -> Reply<Token> {
    match authority(&context, GuestOperation::Token(request)).await? {
        GuestReply::Token(token) => Ok(Json(token)),
        _ => Err(unexpected()),
    }
}

async fn certificate(
    State(context): State<Arc<Context>>,
    Json(request): Json<CertificateRequest>,
) -> Reply<Certificate> {
    match authority(&context, GuestOperation::Certificate(request)).await? {
        GuestReply::Certificate(certificate) => Ok(Json(*certificate)),
        _ => Err(unexpected()),
    }
}

async fn bound_secrets(
    State(context): State<Arc<Context>>,
    Json(request): Json<SecretsRequest>,
) -> Reply<SecretValues> {
    match authority(&context, GuestOperation::Secrets(request)).await? {
        GuestReply::Secrets(values) => Ok(Json(values)),
        _ => Err(unexpected()),
    }
}

async fn issued_credentials(
    State(context): State<Arc<Context>>,
    Json(request): Json<CredentialsRequest>,
) -> Reply<CredentialValues> {
    match authority(&context, GuestOperation::Credentials(request)).await? {
        GuestReply::Credentials(values) => Ok(Json(values)),
        _ => Err(unexpected()),
    }
}

async fn brokers(State(context): State<Arc<Context>>) -> Reply<Vec<Broker>> {
    match authority(&context, GuestOperation::Brokers).await? {
        GuestReply::Brokers(brokers) => Ok(Json(brokers)),
        _ => Err(unexpected()),
    }
}

// The project's events the spec lets the guest read. One decision waits for
// a commit at most `MAX_DECISION_WAIT`, so a longer `wait_ms` loops.
async fn events(
    State(context): State<Arc<Context>>,
    query: Parameters<EventQuery>,
) -> Reply<EventPage> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms, Duration::ZERO);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let operation = GuestOperation::Events(EventQuery {
            wait_ms: Some(remaining.min(MAX_DECISION_WAIT).as_millis() as u64),
            ..query.clone()
        });
        let GuestReply::Events(page) = authority(&context, operation).await? else {
            return Err(unexpected());
        };
        if !page.events.is_empty() || Instant::now() >= deadline {
            return Ok(Json(page));
        }
    }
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
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let operation = GuestOperation::Service {
            name: name.clone(),
            after: query.after.clone(),
            wait_ms: remaining.min(MAX_DECISION_WAIT).as_millis() as u64,
        };
        let GuestReply::Service(view) = authority(&context, operation).await? else {
            return Err(unexpected());
        };
        if query.after.as_ref() != Some(&view.version) || Instant::now() >= deadline {
            return Ok(Json(view));
        }
    }
}

async fn scripts(State(context): State<Arc<Context>>) -> Reply<HostView> {
    match script(&context, ScriptOperation::List).await? {
        GuestReply::Scripts(scripts) => Ok(Json(scripts)),
        _ => Err(unexpected()),
    }
}

async fn script_version(
    State(context): State<Arc<Context>>,
    Path(version): Path<ContentDigest>,
) -> Reply<LoadedVersion> {
    match script(&context, ScriptOperation::Load { version }).await? {
        GuestReply::ScriptVersion(loaded) => Ok(Json(*loaded)),
        _ => Err(unexpected()),
    }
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
    match script(&context, operation).await? {
        GuestReply::Done => Ok(StatusCode::NO_CONTENT),
        _ => Err(unexpected()),
    }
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
    match script(&context, operation).await? {
        GuestReply::Claimed(claimed) => Ok(Json(claimed)),
        _ => Err(unexpected()),
    }
}

async fn script_meters(State(context): State<Arc<Context>>, body: Body) -> Result<StatusCode> {
    let report: MeterReport =
        json_body(body, MAX_COMMAND_BYTES, "invalid script meter report").await?;
    report.validate()?;
    match script(&context, ScriptOperation::Meters { report }).await? {
        GuestReply::Done => Ok(StatusCode::NO_CONTENT),
        _ => Err(unexpected()),
    }
}

async fn script(context: &Context, operation: ScriptOperation) -> Result<GuestReply> {
    authority(context, GuestOperation::Script(operation)).await
}

async fn ledgers(State(context): State<Arc<Context>>) -> Json<Vec<LedgerBinding>> {
    Json(bindings(&context))
}

async fn list_children(State(context): State<Arc<Context>>) -> Reply<Vec<Child>> {
    match child(&context, ChildOperation::List).await? {
        GuestReply::Children(children) => Ok(Json(children)),
        _ => Err(unexpected()),
    }
}

async fn spawn_child(
    State(context): State<Arc<Context>>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Child> {
    let request = request_id(&headers)?;
    let spec: Spec = json_body(body, MAX_DEFINITION_BYTES, "invalid child definition").await?;
    let operation = ChildOperation::Spawn {
        request,
        spec: Box::new(spec),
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
    settle(
        deadline,
        move || described(context, ChildOperation::Inspect { name: name.clone() }),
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
    let logs = move || async move {
        match child(context, operation.clone()).await? {
            GuestReply::Logs(logs) => Ok(logs),
            _ => Err(unexpected()),
        }
    };
    settle(deadline, logs, |logs| !logs.text.is_empty())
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
) -> Reply<capsid_protocol::GuestResult> {
    let query = parameters(query)?;
    let operation = ChildOperation::Result {
        name,
        replica: query.replica,
        attempt: query.attempt,
        offset: query.offset,
    };
    match child(&context, operation).await? {
        GuestReply::Result(chunk) => {
            chunk.validate()?;
            Ok(Json(chunk))
        }
        _ => Err(unexpected()),
    }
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

async fn append(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<AppendParameters>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Index> {
    let binding = binding(&context, &name)?;
    let append = AppendRequest {
        request_id: request_id(&headers)?,
        lease: lease_token(&headers)?,
        expected_next: parameters(query)?.expect_next,
        data: json_body(body, MAX_ENTRY_BYTES, "body is not JSON").await?,
    };
    append.encoded()?;
    match ledger_reply(&context, binding, LedgerOperation::Append(append)).await? {
        LedgerReply::Appended(appended) => Ok(Json(Index {
            index: appended.index,
        })),
        _ => Err(unexpected()),
    }
}

async fn snapshot(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<SnapshotParameters>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Index> {
    let binding = binding(&context, &name)?;
    let snapshot = SnapshotRequest {
        request_id: request_id(&headers)?,
        lease: lease_token(&headers)?,
        index: parameters(query)?
            .index
            .ok_or_else(|| Error::invalid("snapshot requires ?index=N"))?,
        data: json_body(body, MAX_SNAPSHOT_BYTES, "body is not JSON").await?,
    };
    snapshot.encoded()?;
    match ledger_reply(&context, binding, LedgerOperation::Snapshot(snapshot)).await? {
        LedgerReply::Snapshot(snapshot) => Ok(Json(Index {
            index: snapshot.index,
        })),
        _ => Err(unexpected()),
    }
}

async fn lease(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<LeaseParameters>,
) -> Reply<Option<Lease>> {
    let binding = binding(&context, &name)?;
    let query = parameters(query)?;
    let operation = LeaseRequest {
        ttl_ms: query.ttl_ms.unwrap_or(DEFAULT_LEASE_TTL_MS),
        release: query.release,
    };
    match ledger_reply(&context, binding, LedgerOperation::Lease(operation)).await? {
        LedgerReply::Lease(lease) => Ok(Json(lease)),
        _ => Err(unexpected()),
    }
}

async fn read(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    query: Parameters<ReadParameters>,
) -> Reply<Page> {
    let binding = binding(&context, &name)?;
    let query = parameters(query)?;
    let range = LedgerQuery {
        from: query.from.unwrap_or(1),
        limit: query.limit.unwrap_or(MAX_READ_ENTRIES),
    };
    // Each decision waits for an append where the ledger lives, so an
    // idle reader costs one call per `MAX_DECISION_WAIT`, not a poll.
    let deadline = deadline(query.wait_ms, Duration::ZERO);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let read = LedgerOperation::Read {
            query: range,
            wait_ms: remaining.min(MAX_DECISION_WAIT).as_millis() as u64,
        };
        let LedgerReply::Page(page) = ledger_reply(&context, binding, read).await? else {
            return Err(Error::internal("ledger authority returned an append"));
        };
        if !page.entries.is_empty() || page.snapshot.is_some() || Instant::now() >= deadline {
            return Ok(Json(page));
        }
    }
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
    let command = settle(
        deadline,
        move || {
            let known = first.take();
            async move {
                match known {
                    Some(command) => Ok(command),
                    None => {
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
            }
        },
        |command| !matches!(command, ChildCommand::Running { .. }),
    )
    .await?;
    Ok(Json(CommandStatus { request, command }))
}

// Polls `probe` until `done` holds or the deadline passes, answering with the last value.
async fn settle<T, F, P>(deadline: Instant, mut probe: P, done: impl Fn(&T) -> bool) -> Result<T>
where
    P: FnMut() -> F,
    F: Future<Output = Result<T>>,
{
    loop {
        let value = probe().await?;
        if done(&value) || Instant::now() >= deadline {
            return Ok(value);
        }

        tokio::time::sleep(ATTACH_INTERVAL).await;
    }
}

fn parameters<T>(query: Parameters<T>) -> Result<T> {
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

fn unexpected() -> Error {
    Error::internal("guest authority returned an unexpected reply")
}

async fn child(context: &Context, operation: ChildOperation) -> Result<GuestReply> {
    authority(context, GuestOperation::Child(operation)).await
}

async fn described(context: &Context, operation: ChildOperation) -> Result<Child> {
    match child(context, operation).await? {
        GuestReply::Child(child) => Ok(*child),
        _ => Err(unexpected()),
    }
}

async fn command_state(context: &Context, operation: ChildOperation) -> Result<ChildCommand> {
    match child(context, operation).await? {
        GuestReply::Command(command) => Ok(command),
        _ => Err(unexpected()),
    }
}

#[derive(Serialize)]
struct Index {
    index: u64,
}

fn request_id(headers: &HeaderMap) -> Result<RequestId> {
    match headers.get(REQUEST_HEADER) {
        Some(value) => value
            .to_str()
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| Error::invalid(format!("{REQUEST_HEADER} must be a UUID"))),
        None => Ok(RequestId::new()),
    }
}

fn lease_token(headers: &HeaderMap) -> Result<Option<LeaseToken>> {
    headers
        .get(LEASE_HEADER)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.parse::<LeaseToken>().ok())
                .ok_or_else(|| Error::invalid(format!("{LEASE_HEADER} must be a lease token")))
        })
        .transpose()
}

async fn json_body<T: DeserializeOwned>(body: Body, limit: usize, invalid: &str) -> Result<T> {
    let body = axum::body::to_bytes(body, limit)
        .await
        .map_err(|_| Error::invalid("request body exceeds its size limit"))?;
    serde_json::from_slice(&body)
        .map_err(|error| Error::invalid(invalid.to_owned()).with_source(error))
}

fn binding<'a>(context: &'a Context, name: &str) -> Result<&'a Binding> {
    context
        .instance
        .spec
        .ledgers
        .iter()
        .find(|binding| binding.name == name)
        .ok_or_else(|| Error::not_found("this sandbox binds no such ledger"))
}

async fn ledger_reply(
    context: &Context,
    binding: &Binding,
    operation: LedgerOperation,
) -> Result<LedgerReply> {
    let ledger = binding
        .ledger
        .ok_or_else(|| Error::internal("ledger binding was not pinned"))?;
    match authority(context, GuestOperation::Ledger { ledger, operation }).await? {
        GuestReply::Ledger(reply) => Ok(reply),
        _ => Err(unexpected()),
    }
}
