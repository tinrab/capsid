use std::{collections::BTreeMap, ffi::OsString, fs, path::PathBuf, process::ExitCode};

use anyhow::{Context as _, Result, bail};
use capsid_model::{
    IdempotentRequest, Instance, InstanceSpec, Operation, RunSpec, access, api, checkpoint, event,
    function, kind, project, run, usage,
};
use capsid_protocol::{GuestResult, session};
use schemars::{JsonSchema, SchemaGenerator, generate::SchemaSettings};
use serde_json::{Value, json};

// Where the TypeScript SDK reads the schema from, relative to the repository.
const OUTPUT: &str = "sdk/typescript/sdk/schema/api.json";

// Writes the JSON Schema of the API types that the TypeScript SDK uses, or
// with `--check` fails when the written one differs from the model.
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
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join(OUTPUT);
    let mut text = serde_json::to_string_pretty(&schema())?;
    text.push('\n');
    if check {
        let written = fs::read_to_string(&path).unwrap_or_default();
        if written != text {
            bail!("{OUTPUT} differs from the model; run `cargo xtask api-schema`");
        }
        return Ok(());
    }

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&path, text).with_context(|| format!("write {OUTPUT}"))
}

fn schema() -> Value {
    let mut generator = SchemaSettings::draft2020_12().into_generator();
    roots(&mut generator);
    let definitions: BTreeMap<String, Value> = generator
        .definitions()
        .iter()
        .map(|(name, schema)| (name.clone(), schema.clone()))
        .collect();
    json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$defs": definitions,
    })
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
    root::<api::ExecRequest>(generator);
    root::<api::ExecSessionRequest>(generator);
    root::<api::FsRequest>(generator);
    root::<api::FsReply>(generator);
    root::<api::Limits>(generator);
    root::<Instance>(generator);
    root::<InstanceSpec>(generator);
    root::<RunSpec>(generator);
    root::<run::RunResponse>(generator);
    root::<Operation>(generator);
    root::<IdempotentRequest>(generator);
    root::<GuestResult>(generator);
    root::<session::Input>(generator);
    root::<session::Event>(generator);
    root::<checkpoint::Checkpoint>(generator);
    root::<checkpoint::CreateRequest>(generator);
    root::<checkpoint::ForkRequest>(generator);
    root::<checkpoint::RestoreReply>(generator);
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
    root::<kind::PutKind>(generator);
    root::<kind::CustomObject>(generator);
    root::<kind::ApplyObject>(generator);
    root::<kind::RemoveObject>(generator);
    root::<kind::WorkClaim>(generator);
    root::<kind::Work>(generator);
    root::<kind::PutStatus>(generator);
    root::<kind::PutFinalizer>(generator);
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
}
