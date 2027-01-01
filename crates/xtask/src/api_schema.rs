use std::{
    collections::BTreeMap, ffi::OsString, fmt::Write as _, fs, path::PathBuf, process::ExitCode,
};

use anyhow::{Context as _, Result, bail};
use capsid_model::{
    IdempotentRequest, Instance, InstanceSpec, Operation, RunSpec, access, api, bucket, bundle,
    change::ChangeRequest,
    checkpoint, durable,
    edge::links::{CreateLink, Link, LiveLink},
    egress, event,
    files::{FsReply, FsRequest},
    fork::{Fork, ForkRequest},
    function, guest_api,
    image::{request::ImageOperation, version},
    kind, ledger,
    private_network::ServiceView,
    project, run, usage,
};
use capsid_protocol::{GuestResult, MAX_FRAME_BYTES, fs as files, guest, identity, session};
use schemars::{JsonSchema, SchemaGenerator, generate::SchemaSettings};
use serde_json::{Value, json};

// Where the SDKs read what they share with the model, relative to the
// repository.
const SCHEMA: &str = "sdk/typescript/sdk/schema/api.json";

const TYPESCRIPT_CONSTANTS: &str = "sdk/typescript/sdk/src/generated/constants.ts";

const PYTHON_CONSTANTS: &str = "sdk/python/capsidpy/constants.py";

// Writes the JSON Schema of the API types that the TypeScript SDK uses and
// the constants of both SDKs, or with `--check` fails when the written ones
// differ from the model.
pub(crate) fn run(args: &[OsString]) -> ExitCode {
    let check = args.iter().any(|arg| arg == "--check");
    match write(check) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("api-schema: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn write(check: bool) -> Result<()> {
    let mut schema = serde_json::to_string_pretty(&schema()?)?;
    schema.push('\n');
    output(SCHEMA, &schema, check)?;
    output(TYPESCRIPT_CONSTANTS, &typescript_constants()?, check)?;
    output(PYTHON_CONSTANTS, &python_constants()?, check)
}

fn output(name: &str, text: &str, check: bool) -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(name);
    if check {
        let written = fs::read_to_string(&path).unwrap_or_default();
        if written != text {
            bail!("{name} differs from the model; run `cargo xtask api-schema`");
        }
        return Ok(());
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&path, text).with_context(|| format!("write {name}"))
}

fn typescript_constants() -> Result<String> {
    let mut text =
        "// Written by `cargo xtask api-schema` from the model; don't edit by hand.\n\n".to_owned();
    for (name, value) in shared_constants().into_iter().chain(client_constants()) {
        writeln!(text, "export const {name} = {value};")?;
    }
    Ok(text)
}

fn python_constants() -> Result<String> {
    let mut text =
        "# Written by `cargo xtask api-schema` from the model; don't edit by hand.\n\n".to_owned();
    for (name, value) in shared_constants().into_iter().chain(app_constants()) {
        writeln!(text, "{name} = {value}")?;
    }
    Ok(text)
}

// What both SDKs repeat of the model and the guest protocol, under the same
// names. A number or a string in JSON reads the same in both languages.
fn shared_constants() -> Vec<(&'static str, Value)> {
    vec![
        ("GUEST_SOCKET", json!(guest::SOCKET)),
        ("REQUEST_HEADER", json!(guest::REQUEST_HEADER)),
        ("TCP_PROTOCOL", json!(api::TCP_PROTOCOL)),
        ("MAX_FILE_PIECE_BYTES", json!(files::MAX_DATA_BYTES)),
        ("MAX_PAYLOAD_BYTES", json!(function::MAX_PAYLOAD_BYTES)),
        ("MAX_PAYLOAD_PARTS", json!(function::MAX_PARTS)),
        ("MAX_WORK_WAIT_MS", json!(kind::MAX_WORK_WAIT_MS)),
        (
            "BUCKET_METADATA_PREFIX",
            json!(bucket::METADATA_HEADER_PREFIX),
        ),
        (
            "SNAPSHOT_OBJECTS_TYPE",
            json!(ledger::SNAPSHOT_OBJECTS_TYPE),
        ),
        ("SNAPSHOT_INDEX_HEADER", json!(guest::SNAPSHOT_INDEX_HEADER)),
        (
            "SNAPSHOT_DIGEST_HEADER",
            json!(guest::SNAPSHOT_DIGEST_HEADER),
        ),
        ("MAX_LEDGER_WAIT_MS", json!(ledger::MAX_WAIT_MS)),
    ]
}

// What only the TypeScript SDK needs, whose client speaks the daemon's API
// itself, where the Python SDK runs `capsid`.
fn client_constants() -> Vec<(&'static str, Value)> {
    vec![
        ("API_VERSION", json!(api::VERSION)),
        ("EXEC_PROTOCOL", json!(api::EXEC_PROTOCOL)),
        ("VERSION_HEADER", json!(api::VERSION_HEADER)),
        ("PROJECT_HEADER", json!(api::PROJECT_HEADER)),
        ("NEXT_HEADER", json!(api::NEXT_HEADER)),
        ("FOLLOWER_HEADER", json!(api::FOLLOWER_HEADER)),
        ("LEADER_NODE_HEADER", json!(api::LEADER_NODE_HEADER)),
        ("MAX_FRAME_BYTES", json!(MAX_FRAME_BYTES)),
        ("SESSION_CHUNK_BYTES", json!(session::CHUNK)),
    ]
}

// What only the Python SDK needs, which deploys functions and durable
// classes and runs them in their sandboxes.
fn app_constants() -> Vec<(&'static str, Value)> {
    vec![
        ("MAX_BUNDLE_BYTES", json!(bundle::MAX_BYTES)),
        ("MAX_BUNDLE_ENTRIES", json!(bundle::MAX_ENTRIES)),
        ("MAX_BATCH", json!(function::MAX_BATCH)),
        ("MAX_BATCH_BYTES", json!(function::MAX_BATCH_BYTES)),
        ("MAX_STEP_BYTES", json!(function::MAX_STEP_BYTES)),
        ("MAX_SLEEP_MS", json!(function::MAX_SLEEP_MS)),
        ("MAX_DURABLE_CLASS_NAME", json!(durable::MAX_CLASS_NAME_LEN)),
        ("DURABLE_METHOD_HEADER", json!(durable::METHOD_HEADER)),
        ("DURABLE_FAILURE_HEADER", json!(durable::FAILURE_HEADER)),
        ("DURABLE_KEY_VARIABLE", json!(guest::DURABLE_KEY_VARIABLE)),
        ("ALARM_DELIVERY_PATH", json!(guest::ALARM_DELIVERY_PATH)),
    ]
}

fn schema() -> Result<Value> {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    roots(&mut generator);
    let definitions: BTreeMap<String, Value> = generator
        .definitions()
        .iter()
        .map(|(name, schema)| (name.clone(), schema.clone()))
        .collect();
    // Schemars numbers types that share a name, in the order it meets them.
    if let Some(name) = definitions.keys().find(|name| {
        definitions.contains_key(name.trim_end_matches(|end: char| end.is_ascii_digit()))
            && name.ends_with(|end: char| end.is_ascii_digit())
    }) {
        bail!(
            "two types share the name of `{name}`; give one another with `schemars(rename = \"..\")`"
        );
    }
    Ok(json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$defs": definitions,
    }))
}

fn root<T: JsonSchema>(generator: &mut SchemaGenerator) {
    generator.subschema_for::<T>();
}

// The request and reply types of the routes the SDK calls; the schema holds
// them and every type they reach.
fn roots(generator: &mut SchemaGenerator) {
    root::<api::FailureBody<'static>>(generator);
    root::<api::CreateRequest>(generator);
    root::<api::RunRequest>(generator);
    root::<api::Creation>(generator);
    root::<api::InstanceRequest>(generator);
    root::<api::RemoveRequest>(generator);
    root::<ChangeRequest>(generator);
    root::<api::ExecRequest>(generator);
    root::<api::SignalRequest>(generator);
    root::<FsRequest>(generator);
    root::<FsReply>(generator);
    root::<api::Limits>(generator);
    root::<Instance>(generator);
    root::<InstanceSpec>(generator);
    root::<RunSpec>(generator);
    root::<run::RunResponse>(generator);
    root::<Operation>(generator);
    root::<IdempotentRequest>(generator);
    root::<CreateLink>(generator);
    root::<Link>(generator);
    root::<LiveLink>(generator);
    root::<GuestResult>(generator);
    root::<session::Input>(generator);
    root::<session::Event>(generator);
    root::<checkpoint::Checkpoint>(generator);
    root::<checkpoint::CreateRequest>(generator);
    root::<ForkRequest>(generator);
    root::<Fork>(generator);
    root::<checkpoint::RestoreReply>(generator);
    root::<api::CommitRequest>(generator);
    root::<ImageOperation>(generator);
    root::<version::ImageList>(generator);
    root::<version::ImageInspection>(generator);
    root::<version::ImageHistory>(generator);
    root::<version::TagRequest>(generator);
    root::<version::RollbackRequest>(generator);
    root::<version::RemoveRequest>(generator);
    root::<version::RemovedImages>(generator);
    root::<event::Page>(generator);
    root::<function::DeployRequest>(generator);
    root::<function::Function>(generator);
    root::<function::SubmitRequest>(generator);
    root::<function::Submitted>(generator);
    root::<function::AnswersRequest>(generator);
    root::<function::Answer>(generator);
    root::<function::Part>(generator);
    root::<function::KeptPart>(generator);
    root::<function::PartRequest>(generator);
    root::<function::CancelRequest>(generator);
    root::<function::Call>(generator);
    root::<kind::Kind>(generator);
    root::<kind::PutKindRequest>(generator);
    root::<kind::CustomObject>(generator);
    root::<kind::ApplyObjectRequest>(generator);
    root::<kind::RemoveObjectRequest>(generator);
    root::<kind::WorkClaim>(generator);
    root::<kind::Work>(generator);
    root::<kind::PutStatusRequest>(generator);
    root::<kind::PutFinalizerRequest>(generator);
    root::<project::Project>(generator);
    root::<project::CreateRequest>(generator);
    root::<access::Token>(generator);
    root::<access::CreateTokenRequest>(generator);
    root::<access::Created>(generator);
    root::<access::Relationship>(generator);
    root::<access::GrantRequest>(generator);
    root::<access::RevokeRequest>(generator);
    root::<access::Whoami>(generator);
    root::<usage::Total>(generator);
    root::<ledger::AppendTo>(generator);
    root::<ledger::ReaderReport>(generator);
    root::<ledger::Appended>(generator);
    root::<ledger::Claimed>(generator);
    root::<ledger::CreateShardsRequest>(generator);
    root::<ledger::PageHeader>(generator);
    root::<ledger::ReadRequest>(generator);
    root::<ledger::SetRequest>(generator);
    root::<ledger::ShardAppend>(generator);
    root::<ledger::ShardList>(generator);
    root::<ledger::AssignmentRequest>(generator);
    root::<ledger::AssignedShards>(generator);
    root::<ledger::ShardRead>(generator);
    root::<ledger::ShardTail>(generator);
    root::<ledger::SnapshotObject>(generator);
    root::<ledger::Tail>(generator);
    root::<ledger::TailRequest>(generator);
    root::<ledger::Trimmed>(generator);
    root::<ledger::WriteFailure>(generator);
    root::<guest_api::Identity>(generator);
    root::<guest_api::Child>(generator);
    root::<guest_api::ChildLogs>(generator);
    root::<guest_api::CommandStatus>(generator);
    root::<guest::LifecyclePage>(generator);
    root::<ServiceView>(generator);
    root::<egress::Status>(generator);
    root::<identity::Certificate>(generator);
}
