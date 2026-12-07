use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, InstanceId, Name, RequestId, SecretBindings, Validate,
    api::route,
    script::{
        CONTROL_PORT, DeployRequest, Inspection, Limits, MAX_MODULES, MAX_SOURCE_BYTES, Module,
        ModuleKind, RollbackRequest, Route, SCRIPT_HEADER, Script, Spec, Version, VersionState,
    },
};
use capsid_protocol::{GuestResult, LOG_RETENTION_BYTES};
use clap::Subcommand;
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::{Instant, sleep},
};

use crate::{cli::RequestArgs, durable::parse_response, output};

const DEFINITION: &str = "script.toml";

const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

const MAX_RESPONSE_BYTES: u64 = 64 * 1024 * 1024;

const DEPLOY_POLL: Duration = Duration::from_millis(250);

const LOG_POLL: Duration = Duration::from_secs(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    // Deploys the script in a directory, or the one a script.toml describes,
    // and waits until a script host has loaded it.
    Deploy {
        path: PathBuf,

        // Return once the version is recorded, without waiting for a host.
        #[arg(long)]
        no_wait: bool,

        #[arg(long, default_value_t = 120)]
        timeout_seconds: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        name: String,
    },

    // Activates an earlier version: the numbered one, or the ready version
    // before the active one.
    Rollback {
        name: String,

        #[arg(long)]
        version: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        name: String,
    },

    // Sends one HTTP request to the script through a script host.
    Fetch {
        name: String,

        #[arg(default_value = "/")]
        path: String,

        #[arg(short = 'X', long, default_value = "GET")]
        method: String,

        #[arg(short = 'd', long)]
        data: Option<String>,

        #[arg(short = 'H', long = "header")]
        headers: Vec<String>,
    },

    // Prints the script's invocation records from every script host.
    Logs {
        name: String,

        // Keep printing records as the hosts write them.
        #[arg(short, long)]
        follow: bool,
    },
}

// script.toml: a script's spec, with its secrets written ENV = "UUID:REVISION"
// and the module files it deploys.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: Name,

    #[serde(default = "main_default")]
    main: String,

    // Module files relative to the definition; without them, every file with
    // a module extension under its directory.
    #[serde(default)]
    modules: Option<Vec<String>>,

    #[serde(default)]
    routes: Vec<Route>,

    #[serde(default)]
    vars: BTreeMap<String, String>,

    #[serde(default)]
    secrets: BTreeMap<String, String>,

    #[serde(default)]
    limits: Limits,

    #[serde(default)]
    crons: Vec<String>,
}

fn main_default() -> String {
    "index.js".to_owned()
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Deploy {
            path,
            no_wait,
            timeout_seconds,
            request,
        } => {
            let deploy = read(&path, request.resolve())?;
            let name = deploy.spec.name.clone();
            let mut version: Version = client.post(route::SCRIPTS, &deploy).await?;
            if !no_wait {
                version = settled(
                    client,
                    name.as_str(),
                    &version,
                    Duration::from_secs(timeout_seconds),
                )
                .await?;
            }

            output::show(json, &version, |out| {
                writeln!(
                    out,
                    "{name} version {} {}",
                    version.number,
                    version.state.as_str()
                )
            })?;
            match (version.state, &version.error) {
                (VersionState::Failed, Some(error)) => Err(Error::invalid(format!(
                    "the script failed to load: {error}"
                ))),
                _ => Ok(ExitCode::SUCCESS),
            }
        }
        Command::Ls => {
            let scripts: Vec<Script> = client.get(route::SCRIPTS).await?;
            output::show(json, &scripts, |out| {
                writeln!(out, "NAME\tACTIVE\tVERSIONS")?;
                for script in &scripts {
                    writeln!(
                        out,
                        "{}\t{}\t{}",
                        script.name,
                        script
                            .active
                            .as_ref()
                            .map_or_else(|| "-".to_owned(), |digest| short(&digest.to_string())),
                        script.next_version - 1
                    )?;
                }
                Ok(())
            })?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Inspect { name } => {
            let inspection: Inspection =
                client.get(&route::script(route::selector(&name)?)).await?;
            output::show(json, &inspection, |out| describe(out, &inspection))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Rollback {
            name,
            version,
            request,
        } => {
            let script: Script = client
                .post(
                    &route::script_rollback(route::selector(&name)?),
                    &RollbackRequest {
                        request_id: request.resolve(),
                        version,
                    },
                )
                .await?;
            output::show(json, &script, |out| {
                writeln!(
                    out,
                    "{} active {}",
                    script.name,
                    script
                        .active
                        .as_ref()
                        .map_or_else(|| "-".to_owned(), |digest| digest.to_string())
                )
            })?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Rm { name } => {
            let script: Script = client
                .post(&route::script_remove(route::selector(&name)?), &())
                .await?;
            output::describe(json, &script)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Fetch {
            name,
            path,
            method,
            data,
            headers,
        } => fetch(client, &name, &path, &method, data.as_deref(), &headers).await,
        Command::Logs { name, follow } => logs(client, &name, follow).await,
    }
}

fn short(digest: &str) -> String {
    digest
        .strip_prefix("sha256:")
        .unwrap_or(digest)
        .chars()
        .take(12)
        .collect()
}

fn describe(out: &mut impl Write, value: &Inspection) -> std::io::Result<()> {
    writeln!(out, "name: {}", value.script.name)?;
    writeln!(
        out,
        "active: {}",
        value
            .script
            .active
            .as_ref()
            .map_or_else(|| "-".to_owned(), |digest| digest.to_string())
    )?;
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
            version.state.as_str(),
            short(&version.id.to_string()),
            version.error.as_deref().unwrap_or("")
        )?;
    }
    Ok(())
}

// Reads script.toml and the module files it names into a deploy request.
fn read(path: &Path, request_id: RequestId) -> Result<DeployRequest> {
    let file = if path.is_dir() {
        path.join(DEFINITION)
    } else {
        path.to_owned()
    };
    let directory = file
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf);
    let definition: Definition = capsid_host::read_toml(&file, MAX_DEFINITION_BYTES)?;
    let mut secrets = SecretBindings::new();
    for (name, reference) in &definition.secrets {
        secrets.insert(name.clone(), reference.parse()?);
    }

    let spec = Spec {
        name: definition.name,
        main: definition.main,
        routes: definition.routes,
        vars: definition.vars,
        secrets,
        limits: definition.limits,
        crons: definition.crons,
    };
    spec.validate()?;
    let names = match definition.modules {
        Some(names) => names,
        None => discover(&directory)?,
    };
    let mut modules = Vec::with_capacity(names.len());
    let mut total = 0usize;
    for name in names {
        let kind = ModuleKind::of(&name)
            .ok_or_else(|| Error::invalid(format!("module {name} has no known extension")))?;
        let source = fs::read_to_string(directory.join(&name))
            .map_err(|error| Error::invalid(format!("module {name}: {error}")))?;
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

// Every module file under `directory`, named by its relative path.
fn discover(directory: &Path) -> Result<Vec<String>> {
    let mut found = Vec::new();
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
            } else if kind.is_file()
                && ModuleKind::of(name).is_some()
                && let Some(text) = path.to_str()
            {
                found.push(text.to_owned());
            }
        }
        if found.len() > MAX_MODULES {
            return Err(Error::invalid(format!(
                "a script has at most {MAX_MODULES} modules; list them in {DEFINITION}"
            )));
        }
    }

    found.sort();
    Ok(found)
}

// Waits until a script host has loaded the version, or `timeout` passes.
async fn settled(
    client: &Client,
    name: &str,
    version: &Version,
    timeout: Duration,
) -> Result<Version> {
    let deadline = Instant::now() + timeout;
    loop {
        let inspection: Inspection = client.get(&route::script(route::selector(name)?)).await?;
        let current = inspection
            .versions
            .into_iter()
            .find(|candidate| candidate.id == version.id)
            .ok_or_else(|| Error::conflict("the deployed version was dropped"))?;
        if current.state != VersionState::Validating {
            return Ok(current);
        }

        if Instant::now() >= deadline {
            let hosts = script_hosts(client).await?;
            return Err(Error::timed_out(if hosts.is_empty() {
                "no script host runs in this project; start one with `capsid run --script-host`"
                    .to_owned()
            } else {
                format!("no script host loaded version {} in time", current.number)
            }));
        }

        sleep(DEPLOY_POLL).await;
    }
}

// The project's script hosts that take traffic.
async fn script_hosts(client: &Client) -> Result<Vec<Instance>> {
    let instances: Vec<Instance> = client.get(route::INSTANCES).await?;
    Ok(instances
        .into_iter()
        .filter(|instance| instance.spec.script_host && instance.serves_traffic())
        .collect())
}

async fn fetch(
    client: &Client,
    name: &str,
    path: &str,
    method: &str,
    data: Option<&str>,
    headers: &[String],
) -> Result<ExitCode> {
    if !path.starts_with('/') || path.contains(['\r', '\n', ' ']) {
        return Err(Error::invalid(
            "the request path starts with / and has no spaces",
        ));
    }

    if method.is_empty() || !method.bytes().all(|byte| byte.is_ascii_uppercase()) {
        return Err(Error::invalid(
            "the request method is an uppercase word such as GET",
        ));
    }

    let mut extra = String::new();
    for header in headers {
        let (field, value) = header
            .split_once(':')
            .ok_or_else(|| Error::invalid("a header is written NAME: VALUE"))?;
        if field.is_empty()
            || !field
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            || value.contains(['\r', '\n'])
        {
            return Err(Error::invalid(format!("invalid header {header:?}")));
        }

        extra.push_str(&format!("{field}: {}\r\n", value.trim()));
    }

    let host = script_hosts(client)
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| {
            Error::conflict(
                "no script host runs in this project; start one with `capsid run --script-host`",
            )
        })?;
    let mut remote = client.attach_tcp(host.id, CONTROL_PORT).await?;
    let body = data.unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.0\r\nHost: {name}\r\n{SCRIPT_HEADER}: {name}\r\n{extra}Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    remote.write_all(request.as_bytes()).await?;
    remote.flush().await?;
    let mut response = Vec::new();
    (&mut remote)
        .take(MAX_RESPONSE_BYTES)
        .read_to_end(&mut response)
        .await?;
    let (status, body) = parse_response(&response)?;
    std::io::stdout().write_all(body)?;
    if (200..400).contains(&status) {
        Ok(ExitCode::SUCCESS)
    } else {
        eprintln!("HTTP status {status}");
        Ok(ExitCode::FAILURE)
    }
}

// Prints the invocation records the script hosts logged for `name`; a host
// keeps its recent output only.
async fn logs(client: &Client, name: &str, follow: bool) -> Result<ExitCode> {
    let mut stdout = output::stdout();
    // Where each host attempt's log was read up to, and its unfinished line.
    let mut cursors: HashMap<(InstanceId, AttemptId), (u64, Vec<u8>)> = HashMap::new();
    loop {
        for host in script_hosts(client).await? {
            let (offset, pending) = cursors.entry((host.id, host.attempt)).or_default();
            let mut read = 0;
            while read < LOG_RETENTION_BYTES {
                let result: GuestResult = client
                    .get(&format!(
                        "{}?offset={offset}&attempt={}",
                        route::instance_logs(host.id),
                        host.attempt
                    ))
                    .await?;
                let GuestResult::Logs {
                    next_offset, bytes, ..
                } = result
                else {
                    return Err(Error::internal("unexpected log response"));
                };
                if bytes.is_empty() {
                    break;
                }

                pending.extend_from_slice(&bytes);
                read += bytes.len();
                *offset = next_offset;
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
                if record.get("script").and_then(serde_json::Value::as_str) == Some(name) {
                    stdout.write_all(line)?;
                    stdout.write_all(b"\n")?;
                }
            }
        }

        stdout.flush()?;
        if !follow {
            return Ok(ExitCode::SUCCESS);
        }

        sleep(LOG_POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_directory_deploys_its_definition_and_module_files() -> Result {
        let directory = tempfile::tempdir()?;
        fs::write(
            directory.path().join(DEFINITION),
            "name = \"hello\"\nroutes = [{ path = \"/\" }]\n[vars]\nGREETING = \"hi\"\n",
        )?;
        fs::write(directory.path().join("index.js"), "export default {}")?;
        fs::create_dir(directory.path().join("lib"))?;
        fs::write(directory.path().join("lib/data.json"), "{\"a\": 1}")?;
        fs::write(directory.path().join("README"), "ignored")?;
        let deploy = read(directory.path(), RequestId::new())?;
        assert_eq!(deploy.spec.main, "index.js");
        let names: Vec<_> = deploy
            .modules
            .iter()
            .map(|module| module.name.as_str())
            .collect();
        assert_eq!(names, ["index.js", "lib/data.json"]);
        assert_eq!(deploy.modules[1].kind, ModuleKind::Json);
        Ok(())
    }

    #[test]
    fn test_the_example_scripts_deploy() -> Result {
        let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/scripts");
        let mut checked = 0;
        for directory in fs::read_dir(examples)? {
            let deploy = read(&directory?.path(), RequestId::new())?;
            capsid_model::script::canonical_modules(&deploy.spec, deploy.modules)?;
            checked += 1;
        }
        assert!(checked >= 1);
        Ok(())
    }
}
