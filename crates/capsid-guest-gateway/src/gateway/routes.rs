use std::{io::Write as _, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Request, State},
    middleware,
    response::Response,
    routing::{any, get, post, put},
};
use capsid_core::{
    files,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::read_body;
use capsid_model::{
    InstanceSpec, Name, ca,
    event::{Page as EventPage, Query as EventQuery},
    guest_api::{Identity, MountedVolume},
    kms,
    private_network::ServiceView,
    run::MAX_RESULT_BYTES,
    script::SCRIPT_HEADER,
    workload::{Handover, REPLICA_ENVIRONMENT, REPLICA_ORDINAL_ENVIRONMENT, WORKLOAD_ENVIRONMENT},
};
use capsid_protocol::{
    ContentDigest,
    guest::{
        API_PATH, DURABLES_PATH, PATH_PREFIX, SELF_STOP_PATH, STORAGE_ALARM_PATH,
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
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{
    CaOperation, GuestOperation,
    gateway::{
        Context, MAX_DEFINITION_BYTES, UNKNOWN_ENDPOINT, api, ask, buckets, calls, children,
        disturbance, durables, kinds, ledgers, many_shards,
        request::{Parameters, Reply, deadline, json_body, long_poll, parameters},
        s3, scripts, storage,
    },
};

// The largest message or ciphertext with its signature and context, in
// base64.
const MAX_KMS_BYTES: usize = bytes_usize(256 * KIB);

pub(crate) fn router(context: Arc<Context>) -> Router {
    let routes = Router::new()
        .route("/self", get(identity))
        .route(SELF_STOP_PATH, post(answer_stop))
        .route(TOKEN_PATH, post(token))
        .route(CERTIFICATE_PATH, post(certificate))
        .route(secrets::PATH, post(bound_secrets))
        .route(credentials::PATH, post(issued_credentials))
        .route("/result", post(result))
        .route("/events", get(events))
        .route("/services/{name}", get(service))
        .route("/scripts", get(scripts::list))
        .route("/script-versions/{version}", get(scripts::load))
        .route(
            "/script-versions/{version}/validated",
            post(scripts::validated),
        )
        .route("/scripts/{name}/crons", post(scripts::claim_cron))
        .route("/scripts/{name}/events", post(scripts::claim_events))
        .route("/kinds/{kind}/work", post(kinds::work))
        .route("/kinds/{kind}/objects/{object}/status", post(kinds::status))
        .route(
            "/kinds/{kind}/objects/{object}/finalizer",
            post(kinds::finalizer),
        )
        .route("/script-meters", post(scripts::report_meters))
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
        .route("/calls/next", post(calls::next))
        .route("/calls/setup-failed", post(calls::setup_failed))
        .route("/calls/{call}", post(calls::report))
        .route("/calls/{call}/stream", post(calls::write_stream))
        .route("/calls/{call}/input/{index}", get(calls::input_part))
        .route(
            "/calls/{call}/steps/{name}",
            get(calls::read_step).put(calls::record_step),
        )
        .route("/calls/{call}/sleeps/{name}", post(calls::sleep))
        .route("/calls/{call}/messages/{name}", post(calls::receive))
        .route("/call-parts", post(calls::keep_result_part))
        .route("/functions/{function}/calls", post(calls::submit))
        .route("/functions/{function}/answers", post(calls::answers))
        .route("/functions/{function}/stream", post(calls::read_stream))
        .route("/functions/{function}/parts", post(calls::keep_input_part))
        .route("/functions/{function}/result", post(calls::result_part))
        .route("/functions/{function}/cancel", post(calls::cancel))
        .route("/functions/{function}/messages", post(calls::send_message))
        .route("/buckets", get(buckets::list_bound))
        .route(
            "/buckets/{bucket}/objects",
            get(buckets::get_object)
                .put(buckets::put_object)
                .delete(buckets::delete_object),
        )
        .route("/buckets/{bucket}/head", get(buckets::head_object))
        .route("/buckets/{bucket}/copy", post(buckets::copy_object))
        .route("/buckets/{bucket}/delete", post(buckets::delete_objects))
        .route("/buckets/{bucket}/list", get(buckets::list_objects))
        .route("/kms/{name}", post(kms_operation))
        .route("/ca/{name}/issue", post(ca_issue))
        .route("/ca/{name}/bundle", get(ca_bundle))
        .route("/ca/{name}/sign-host", post(ca_sign_host))
        .route("/self/shards", post(ledgers::assigned_shards))
        .route("/ledgers", get(ledgers::list))
        .route(
            "/ledgers/{name}/entries",
            post(ledgers::append).get(ledgers::read),
        )
        .route(
            "/ledgers/{name}/shards",
            get(ledgers::shards).post(ledgers::create_shards),
        )
        .route("/ledgers/{name}/reader", put(ledgers::report_reader))
        .route("/ledgers/{name}/read", post(many_shards::read))
        .route("/ledgers/{name}/append", post(many_shards::append))
        .route(
            "/ledgers/{name}/tail",
            get(ledgers::tail).post(many_shards::tail),
        )
        .route("/ledgers/{name}/claim", post(ledgers::claim))
        .route("/ledgers/{name}/release", post(ledgers::release))
        .route("/ledgers/{name}/end", post(ledgers::end))
        .route("/ledgers/{name}/trim", post(ledgers::trim))
        .route("/ledgers/{name}/snapshots", get(ledgers::snapshots))
        .route(
            "/ledgers/{name}/snapshots/{index}",
            put(ledgers::put_snapshot).get(ledgers::get_snapshot),
        )
        .route("/children", get(children::list).post(children::spawn))
        .route(
            "/children/{name}",
            get(children::inspect).delete(children::remove),
        )
        .route("/children/{name}/logs", get(children::logs))
        .route("/children/{name}/result", get(children::result))
        .route("/children/{name}/exec", post(children::exec))
        .route(
            "/children/{name}/exec/{request}",
            get(children::exec_output),
        );
    Router::new()
        .nest(PATH_PREFIX, routes)
        // Every other path is the S3 form: no bucket is named `v1`.
        .fallback(s3::serve)
        .method_not_allowed_fallback(unknown)
        .layer(middleware::from_fn_with_state(Arc::clone(&context), acting))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&context),
            disturbance::disturb,
        ))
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

async fn answer_stop(State(context): State<Arc<Context>>) -> Reply<Handover> {
    Ok(Json(ask(&context, GuestOperation::AnswerStop).await?))
}

fn volumes(spec: &InstanceSpec) -> Vec<MountedVolume> {
    spec.mounts
        .iter()
        .map(|mount| MountedVolume {
            path: mount.target.clone(),
            read_only: mount.read_only,
            replaced: spec
                .rebuild
                .as_ref()
                .and_then(|rebuild| rebuild.replaced.get(&mount.target).copied())
                .unwrap_or_default(),
        })
        .collect()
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
        address: instance.private_address,
        node: instance.worker,
        labels: context.gateway.labels.get(),
        resources: instance.spec.resources.clone(),
        egress: instance.spec.egress,
        ledgers: ledgers::bindings(&context),
        volumes: volumes(&instance.spec),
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
    let bytes = read_body(body, MAX_RESULT_BYTES, "a result").await?;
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

async fn token(State(context): State<Arc<Context>>, body: Body) -> Reply<Token> {
    let request: TokenRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid token request").await?;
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
    body: Body,
) -> Reply<Issued> {
    let request: IssueRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid certificate request").await?;
    let operation = GuestOperation::Ca {
        name: bound_name(&name, "certificate authority")?,
        operation: CaOperation::Issue(request),
    };
    Ok(Json(ask(&context, operation).await?))
}

async fn ca_sign_host(
    State(context): State<Arc<Context>>,
    Path(name): Path<String>,
    body: Body,
) -> Reply<ca::Signed> {
    let request: ca::SignRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid certificate request").await?;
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
    body: Body,
) -> Reply<kms::Answer> {
    let operation: kms::Operation = json_body(body, MAX_KMS_BYTES, "invalid KMS operation").await?;
    let name = bound_name(&name, "KMS key")?;
    Ok(Json(
        ask(&context, GuestOperation::Kms { name, operation }).await?,
    ))
}

async fn certificate(State(context): State<Arc<Context>>, body: Body) -> Reply<Certificate> {
    let request: CertificateRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid certificate request").await?;
    Ok(Json(
        ask(&context, GuestOperation::Certificate(request)).await?,
    ))
}

async fn bound_secrets(State(context): State<Arc<Context>>, body: Body) -> Reply<SecretValues> {
    let request: SecretsRequest =
        json_body(body, MAX_DEFINITION_BYTES, "invalid request for secrets").await?;
    Ok(Json(ask(&context, GuestOperation::Secrets(request)).await?))
}

async fn issued_credentials(
    State(context): State<Arc<Context>>,
    body: Body,
) -> Reply<CredentialValues> {
    let request: CredentialsRequest = json_body(
        body,
        MAX_DEFINITION_BYTES,
        "invalid request for credentials",
    )
    .await?;
    Ok(Json(
        ask(&context, GuestOperation::Credentials(request)).await?,
    ))
}

// The project's events the spec lets the guest read. One decision waits for
// a commit at most `DECISION_TIMEOUT`, so a longer `wait_ms` loops.
async fn events(
    State(context): State<Arc<Context>>,
    query: Parameters<EventQuery>,
) -> Reply<EventPage> {
    let query = parameters(query)?;
    let deadline = deadline(query.wait_ms.unwrap_or(0));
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
    let deadline = deadline(query.wait_ms.unwrap_or(0));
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
