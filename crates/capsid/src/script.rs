use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    AttemptId, ChildBudget, EgressPolicy, Instance, InstanceId, Name, RegistryReference, RequestId,
    Runtime, SecretBindings, Selector, Validate,
    api::route,
    durable::parse_target,
    event,
    image::PushReceipt,
    script::{
        CONTROL_PORT, DeployRequest, HostSettings, HostStatus, Inspection, LimitRequest,
        MAX_MODULES, MAX_SOURCE_BYTES, Module, ModuleKind, PullRequest, PushRequest,
        RollbackRequest, SCRIPT_HEADER, Script, Spec, Version, VersionState, is_typescript,
    },
};
use capsid_protocol::{ContentDigest, LOG_RETENTION_BYTES};
use clap::{
    Args, Subcommand,
    builder::{PossibleValuesParser, TypedValueParser},
};
use hyper::{Request, header::HOST};
use serde::Deserialize;
use tokio::time::sleep;

use crate::{
    cli::{RequestArgs, TargetArgs, WaitArgs},
    definition::read_toml,
    egress, http, image,
    instance::logs::Log,
    output::{self, Output, Table, or_dash},
    wait,
};

const DEFINITION: &str = "script.toml";

// The most files that a deploy names among those it leaves out.
const MAX_LISTED_FILES: usize = 10;

const LOG_INTERVAL: Duration = Duration::from_secs(1);

const DEPLOY_TIMEOUT: Duration = Duration::from_secs(120);

// The runtimes that boot Capsid's own image.
const HOST_RUNTIMES: [Runtime; 2] = [Runtime::Firecracker, Runtime::Gvisor];

// Hex digits of a version's digest in a listing.
const SHORT_DIGEST_LEN: usize = 12;

const NO_SCRIPT_HOST: &str =
    "the project's script host isn't serving yet; `capsid script host` shows its replicas";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Deploy the script in a directory, or the one a script.toml describes, and wait until a script host has loaded it"
    )]
    Deploy(DeployArgs),

    #[command(
        about = "Push a version to a registry as an OCI artifact: the active one, or the numbered one"
    )]
    Push {
        target: Selector,

        reference: RegistryReference,

        #[arg(long, help = "The version's number")]
        version: Option<u64>,
    },

    #[command(about = "List the scripts")]
    Ls,

    #[command(about = "Show a script with its versions")]
    Inspect(TargetArgs),

    #[command(
        about = "Activate an earlier version: the numbered one, or the ready version before the active one"
    )]
    Rollback {
        target: Selector,

        #[arg(long, help = "The version's number")]
        version: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Remove a script")]
    Rm(TargetArgs),

    #[command(about = "Send one HTTP request to the script through a script host")]
    Fetch {
        name: Name,

        #[arg(default_value = "/")]
        path: String,

        #[arg(short = 'X', long, default_value = "GET", help = "The HTTP method")]
        method: String,

        #[arg(short = 'd', long, help = "The body to send")]
        data: Option<String>,

        #[arg(
            short = 'H',
            long = "header",
            value_name = "NAME: VALUE",
            help = "A header to send; repeat for several"
        )]
        headers: Vec<String>,
    },

    #[command(about = "Print the script's invocation records from every script host")]
    Logs {
        name: Name,

        #[arg(short, long, help = "Keep printing records as the hosts write them")]
        follow: bool,

        #[arg(
            long,
            value_name = "CLASS/KEY",
            help = "Print only the records of one durable object of a class the script exports"
        )]
        durable: Option<String>,
    },

    #[command(
        about = "Show the project's script host, which Capsid runs while the project has scripts, and change how it runs"
    )]
    Host(HostArgs),
}

#[derive(Args)]
pub(crate) struct HostArgs {
    #[arg(long, help = "The replicas it keeps; 1 by default")]
    replicas: Option<u16>,

    #[arg(
        long,
        help = "Up to how many replicas it scales for edge requests and CPU; as many as --replicas by default"
    )]
    max_replicas: Option<u16>,

    #[arg(long, help = "The vCPUs of each replica")]
    cpus: Option<u8>,

    #[arg(long, help = "The memory of each replica, which its isolates share")]
    memory_mib: Option<u32>,

    #[arg(long, help = "Where scripts' `fetch` may go: none or public")]
    egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "An egress policy of the project that scripts' `fetch` follows"
    )]
    egress_policy: Option<String>,

    #[arg(
        long,
        value_parser = PossibleValuesParser::new(HOST_RUNTIMES.map(Runtime::as_str))
            .try_map(|name| name.parse::<Runtime>()),
        help = "The runtime of the script host"
    )]
    runtime: Option<Runtime>,
}

impl HostArgs {
    fn changes(&self) -> bool {
        self.replicas.is_some()
            || self.max_replicas.is_some()
            || self.cpus.is_some()
            || self.memory_mib.is_some()
            || self.egress.is_some()
            || self.egress_policy.is_some()
            || self.runtime.is_some()
    }

    async fn apply(self, client: &Client, settings: &mut HostSettings) -> Result<()> {
        if let Some(replicas) = self.replicas {
            // A fixed count stays fixed, and a range reaches at least as far.
            let fixed = settings.max_replicas == settings.replicas;
            settings.replicas = replicas;
            if fixed || settings.max_replicas < replicas {
                settings.max_replicas = replicas;
            }
        }

        if let Some(max_replicas) = self.max_replicas {
            settings.max_replicas = max_replicas;
        }

        if let Some(cpus) = self.cpus {
            settings.vcpus = cpus;
        }

        if let Some(memory_mib) = self.memory_mib {
            settings.memory_mib = memory_mib;
        }

        if let Some(egress) = self.egress {
            settings.egress = egress;
        }

        if let Some(selector) = self.egress_policy {
            settings.egress = egress::selection(client, &selector).await?;
        }

        if let Some(runtime) = self.runtime {
            settings.runtime = runtime;
        }
        Ok(())
    }
}

#[derive(Args)]
pub(crate) struct DeployArgs {
    #[arg(
        help = "A directory, a script.toml, or a registry reference that `capsid script push` wrote"
    )]
    source: String,

    #[command(flatten)]
    wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

// script.toml: a script's spec and the module files it deploys.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Definition {
    name: Name,

    #[serde(default = "main_default")]
    main: String,

    // Module files relative to the definition; without them, every file with
    // a module extension under its directory.
    #[serde(default)]
    modules: Option<Vec<String>>,

    #[serde(default)]
    vars: BTreeMap<String, String>,

    #[serde(default)]
    secrets: SecretBindings,

    #[serde(default)]
    durables: BTreeMap<String, Name>,

    #[serde(default)]
    buckets: BTreeMap<String, Name>,

    // KMS keys by `env` name, written NAME or NAME:encrypt.
    #[serde(default)]
    kms: BTreeMap<String, String>,

    // Certificate authorities by `env` name, written NAME or NAME:trust.
    #[serde(default)]
    ca: BTreeMap<String, String>,

    #[serde(default)]
    functions: BTreeMap<String, Name>,

    // Ledgers by `env` name, written NAME or NAME:read.
    #[serde(default)]
    ledgers: BTreeMap<String, String>,

    #[serde(default)]
    sandboxes: Option<ChildBudget>,

    #[serde(default)]
    events: BTreeSet<event::Kind>,

    #[serde(default)]
    events_below: bool,

    #[serde(default)]
    limits: LimitRequest,

    #[serde(default)]
    crons: Vec<String>,
}

impl Definition {
    pub(crate) fn spec(self) -> Result<Spec> {
        let spec = Spec {
            name: self.name,
            main: self.main,
            vars: self.vars,
            secrets: self.secrets,
            durables: self.durables,
            buckets: self.buckets,
            kms: self
                .kms
                .into_iter()
                .map(|(binding, key)| Ok((binding, key.parse()?)))
                .collect::<Result<_>>()?,
            ca: self
                .ca
                .into_iter()
                .map(|(binding, authority)| Ok((binding, authority.parse()?)))
                .collect::<Result<_>>()?,
            functions: self.functions,
            ledgers: self
                .ledgers
                .into_iter()
                .map(|(binding, ledger)| Ok((binding, ledger.parse()?)))
                .collect::<Result<_>>()?,
            sandboxes: self.sandboxes,
            events: self.events,
            events_below: self.events_below,
            limits: self.limits,
            crons: self.crons,
        };
        spec.validate()?;
        Ok(spec)
    }
}

fn main_default() -> String {
    "index.js".to_owned()
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy(args) => return deploy(client, args, output).await,
        Command::Push {
            target,
            reference,
            version,
        } => {
            let receipt: PushReceipt = client
                .post(
                    route::SCRIPT_PUSHES,
                    &PushRequest {
                        name: target.into(),
                        reference,
                        version,
                    },
                )
                .await?;
            image::show_receipt(&receipt, output)?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let inspection: Inspection = client.get(&route::script(&args.target)).await?;
            output.show(&inspection, |out| describe(out, &inspection))?;
        }
        Command::Rollback {
            target,
            version,
            request,
        } => {
            let request = RollbackRequest {
                request_id: request.announce("script rollback", output),
                version,
            };
            let script: Script = client
                .post(&route::script_rollback(&target), &request)
                .await?;
            output.line(
                &script,
                format_args!("{} active {}", script.name, or_dash(script.active.as_ref())),
            )?;
        }
        Command::Rm(args) => {
            let script: Script = client
                .post_empty(&route::script_remove(&args.target))
                .await?;
            output.line(&script, &script.name)?;
        }
        Command::Fetch {
            name,
            path,
            method,
            data,
            headers,
        } => {
            return fetch(
                client,
                name.as_str(),
                &path,
                &method,
                data.as_deref(),
                &headers,
            )
            .await;
        }
        Command::Logs {
            name,
            follow,
            durable,
        } => {
            if let Some(target) = &durable {
                parse_target(target)?;
            }

            logs(client, name.as_str(), follow, durable.as_deref()).await?;
        }
        Command::Host(args) => host(client, args, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

// A source that is not a file or directory is a registry reference.
async fn deploy(client: &Client, args: DeployArgs, output: Output) -> Result<ExitCode> {
    let request_id = args.request.announce("script deploy", output);
    let path = Path::new(&args.source);
    let mut version: Version = if path.try_exists()? {
        client
            .post(route::SCRIPTS, &read(path, request_id, output)?)
            .await?
    } else {
        let reference: RegistryReference = args.source.parse().map_err(|error| {
            Error::invalid(format!(
                "{} is neither a file, a directory, nor a registry reference",
                args.source
            ))
            .with_source(error)
        })?;
        client
            .post(
                route::SCRIPT_PULLS,
                &PullRequest {
                    request_id,
                    reference,
                },
            )
            .await?
    };
    let name = version.spec.name.clone();
    if let Some(timeout) = args.wait.or(DEPLOY_TIMEOUT) {
        version = settled(client, &name, &version, timeout).await?;
    }

    output.line(
        &version,
        format_args!("{name} version {} {}", version.number, version.state),
    )?;
    if let (VersionState::Failed, Some(error)) = (version.state, &version.error) {
        return Err(Error::invalid(format!(
            "the script failed to load: {error}"
        )));
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let scripts: Vec<Script> = client.get(route::SCRIPTS).await?;
    let mut table = Table::listing(client, "NAME\tACTIVE\tVERSIONS").await?;
    for script in &scripts {
        table.project_row(
            script.project,
            format_args!(
                "{}\t{}\t{}",
                script.name,
                or_dash(script.active.as_ref().map(short)),
                script.next_version - 1
            ),
        );
    }

    output.table(&scripts, table)?;
    Ok(())
}

fn short(digest: &ContentDigest) -> String {
    digest.hex().chars().take(SHORT_DIGEST_LEN).collect()
}

fn describe(out: &mut impl Write, value: &Inspection) -> io::Result<()> {
    writeln!(out, "name: {}", value.script.name)?;
    writeln!(out, "active: {}", or_dash(value.script.active.as_ref()))?;
    writeln!(out, "VERSION\tSTATE\tDIGEST\tERROR")?;
    for version in &value.versions {
        writeln!(
            out,
            "{}{}\t{}\t{}\t{}",
            version.number,
            if value.script.active.as_ref() == Some(&version.id) {
                "*"
            } else {
                ""
            },
            version.state,
            short(&version.id),
            version.error.as_deref().unwrap_or("")
        )?;
    }
    Ok(())
}

// Reads script.toml and the module files it names into a deploy request.
fn read(path: &Path, request_id: RequestId, output: Output) -> Result<DeployRequest> {
    let file = if path.is_dir() {
        path.join(DEFINITION)
    } else {
        path.to_owned()
    };
    let directory = file
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    let mut definition: Definition = read_toml(&file)?;
    let modules = definition.modules.take();
    let spec = definition.spec()?;
    let names = match modules {
        Some(names) => names,
        None => {
            let Discovered {
                modules,
                mut left_out,
            } = discover(&directory)?;
            if !modules.contains(&spec.main)
                && let Some(source) = left_out.iter().find(|name| compiles_to(name, &spec.main))
            {
                return Err(typescript(source, &spec.main));
            }

            if !left_out.is_empty() {
                let more = left_out.len().saturating_sub(MAX_LISTED_FILES);
                left_out.truncate(MAX_LISTED_FILES);
                output.progress(format_args!(
                    "left out, since they aren't modules: {}{}",
                    left_out.join(", "),
                    if more > 0 {
                        format!(", and {more} more")
                    } else {
                        String::new()
                    }
                ));
            }
            modules
        }
    };
    let mut modules = Vec::with_capacity(names.len());
    let mut total = 0usize;
    for name in names {
        if is_typescript(&name) {
            return Err(typescript(&name, &compiled(&name)));
        }

        let kind = ModuleKind::of(&name)
            .ok_or_else(|| Error::invalid(format!("module {name} has no known extension")))?;
        let source = fs::read_to_string(directory.join(&name)).map_err(|error| {
            let error = Error::from(error);
            Error::failure(error.category(), format!("read module {name}")).with_source(error)
        })?;
        total = total.saturating_add(source.len());
        if total > MAX_SOURCE_BYTES {
            return Err(Error::invalid(format!(
                "a script's modules hold at most {MAX_SOURCE_BYTES} bytes"
            )));
        }

        modules.push(Module { name, kind, source });
    }
    Ok(DeployRequest {
        request_id,
        spec,
        modules,
    })
}

// The JavaScript file that the TypeScript file `name` is compiled to.
fn compiled(name: &str) -> String {
    let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
    format!("{stem}.js")
}

fn compiles_to(name: &str, module: &str) -> bool {
    is_typescript(name) && compiled(name) == module
}

fn typescript(source: &str, module: &str) -> Error {
    Error::invalid(format!(
        "{source} is TypeScript, which a script host doesn't run; make JavaScript of it with \
         `npx esbuild {source} --bundle --format=esm --outfile={module}`, and deploy that"
    ))
}

// The files under a script's directory, by their relative paths.
struct Discovered {
    modules: Vec<String>,

    left_out: Vec<String>,
}

fn discover(directory: &Path) -> Result<Discovered> {
    let mut found = Vec::new();
    let mut left_out = Vec::new();
    let mut pending = vec![PathBuf::new()];
    while let Some(relative) = pending.pop() {
        for entry in fs::read_dir(directory.join(&relative))? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            if name.starts_with('.') || name == "node_modules" {
                continue;
            }

            let path = relative.join(name);
            let kind = entry.file_type()?;
            if kind.is_dir() {
                pending.push(path);
            } else if let Some(text) = path.to_str().filter(|text| *text != DEFINITION) {
                let list = if kind.is_file() && ModuleKind::of(name).is_some() {
                    &mut found
                } else {
                    &mut left_out
                };
                list.push(text.to_owned());
            }
        }
        if found.len() > MAX_MODULES {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_MODULES} modules; list them in {DEFINITION}"
            )));
        }
    }

    found.sort();
    left_out.sort();
    Ok(Discovered {
        modules: found,
        left_out,
    })
}

// Waits until a script host has loaded the version, or `timeout` passes.
async fn settled(
    client: &Client,
    name: &Name,
    version: &Version,
    timeout: Duration,
) -> Result<Version> {
    let path = route::script(name);
    let loaded = wait::poll(timeout, async || {
        let inspection: Inspection = client.get(&path).await?;
        let current = inspection
            .versions
            .into_iter()
            .find(|candidate| candidate.id == version.id)
            .ok_or_else(|| Error::conflict("the deployed version was dropped"))?;
        Ok((current.state != VersionState::Validating).then_some(current))
    })
    .await?;
    if let Some(loaded) = loaded {
        return Ok(loaded);
    }

    if script_hosts(client).await?.is_empty() {
        return Err(Error::timed_out(NO_SCRIPT_HOST));
    }
    Err(Error::timed_out(format!(
        "no script host loaded version {} in time",
        version.number
    )))
}

// The project's script hosts that take traffic.
async fn script_hosts(client: &Client) -> Result<Vec<Instance>> {
    let status: HostStatus = client.get(route::SCRIPT_HOST).await?;
    Ok(status
        .instances
        .into_iter()
        .filter(Instance::serves_traffic)
        .collect())
}

async fn host(client: &Client, args: HostArgs, output: Output) -> Result<()> {
    let mut status: HostStatus = client.get(route::SCRIPT_HOST).await?;
    if args.changes() {
        let mut settings = status.settings.clone();
        args.apply(client, &mut settings).await?;
        settings.validate()?;
        status = client.post(route::SCRIPT_HOST, &settings).await?;
    }

    output.show(&status, |out| describe_host(out, &status))?;
    Ok(())
}

fn describe_host(out: &mut impl Write, status: &HostStatus) -> io::Result<()> {
    let settings = &status.settings;
    writeln!(
        out,
        "replicas: {} (up to {})",
        settings.replicas, settings.max_replicas
    )?;
    writeln!(out, "cpus: {}", settings.vcpus)?;
    writeln!(out, "memory_mib: {}", settings.memory_mib)?;
    writeln!(out, "egress: {}", settings.egress)?;
    writeln!(out, "runtime: {}", settings.runtime)?;
    match status.workload {
        Some(workload) => writeln!(
            out,
            "workload: {workload}, {} replicas desired",
            status.desired_replicas
        )?,
        None => writeln!(out, "workload: none; the project has no scripts")?,
    }

    for instance in &status.instances {
        writeln!(
            out,
            "{}\t{}\t{}",
            instance.id, instance.worker, instance.observed
        )?;
    }
    Ok(())
}

async fn fetch(
    client: &Client,
    name: &str,
    path: &str,
    method: &str,
    data: Option<&str>,
    headers: &[String],
) -> Result<ExitCode> {
    http::check_request(method, path)?;
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, name)
        .header(SCRIPT_HEADER, name);
    for header in headers {
        let (field, value) = header
            .split_once(':')
            .ok_or_else(|| Error::invalid("a header is written NAME: VALUE"))?;
        request = request.header(field, value.trim());
    }

    let body = net::body::full(data.unwrap_or_default().to_owned());
    let request = request
        .body(body)
        .map_err(|error| Error::invalid("invalid request").with_source(error))?;

    let host = script_hosts(client)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| Error::conflict(NO_SCRIPT_HOST))?;
    let remote = client.attach_tcp(host.id, CONTROL_PORT).await?;
    http::exchange(remote, request).await
}

// Prints the invocation records the script hosts logged for `name`, or only
// those of the object `durable` names; a host keeps its recent output only.
async fn logs(client: &Client, name: &str, follow: bool, durable: Option<&str>) -> Result<()> {
    let mut stdout = output::stdout();
    // Where each host attempt's log was read up to, and its unfinished line.
    let mut cursors: HashMap<(InstanceId, AttemptId), (u64, Vec<u8>)> = HashMap::new();
    loop {
        for host in script_hosts(client).await? {
            let (offset, pending) = cursors.entry((host.id, host.attempt)).or_default();
            let log = Log {
                instance: host.id,
                attempt: host.attempt,
                serial: false,
            };
            let mut read = 0;
            while read < LOG_RETENTION_BYTES {
                let page = log.read(client, *offset, Duration::ZERO).await?;
                if page.bytes.is_empty() {
                    break;
                }

                pending.extend_from_slice(&page.bytes);
                read += page.bytes.len();
                *offset = page.next;
            }

            let complete = pending
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |end| end + 1);
            for line in pending
                .drain(..complete)
                .as_slice()
                .split(|byte| *byte == b'\n')
            {
                let Ok(record) = serde_json::from_slice::<serde_json::Value>(line) else {
                    continue;
                };
                let field = |field: &str| record.get(field).and_then(serde_json::Value::as_str);
                if field("script") == Some(name)
                    && durable.is_none_or(|durable| field("durable") == Some(durable))
                {
                    stdout.write_all(line)?;
                    stdout.write_all(b"\n")?;
                }
            }
        }

        stdout.flush()?;
        if !follow {
            return Ok(());
        }

        sleep(LOG_INTERVAL).await;
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::script::canonical_modules;

    use super::*;

    #[test]
    fn test_the_example_scripts_deploy() -> Result {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/scripts");
        let mut checked = 0;
        for directory in fs::read_dir(examples)? {
            let directory = directory?.path();
            // `pnpm build` writes the modules of a package.
            if directory.join("package.json").try_exists()?
                && !directory.join("dist").try_exists()?
            {
                continue;
            }

            let deploy = read(&directory, RequestId::new(), Output { json: true })?;
            canonical_modules(&deploy.spec, deploy.modules)?;
            checked += 1;
        }
        assert!(checked >= 1);
        Ok(())
    }
}
