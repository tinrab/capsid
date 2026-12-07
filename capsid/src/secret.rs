use std::{
    io::{self, IsTerminal, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::secret::{HostKey, Value};
use capsid_model::{
    SECRET_NAME, SecretBindings, SecretReference,
    api::{Health, SecretMetadata, route},
    validate_secret_bindings,
};
use clap::Subcommand;
use serde::Serialize;

use crate::{
    cli::{RequestArgs, Scope},
    output,
    project::{self, ProjectNames},
    session,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Keygen {
        #[arg(long)]
        output: PathBuf,
    },

    #[command(flatten)]
    Store(StoreCommand),
}

#[derive(Serialize)]
struct KeyCreated<'a> {
    path: &'a Path,
}

#[derive(Subcommand)]
pub(crate) enum StoreCommand {
    Put {
        name: String,

        #[arg(long)]
        expect: Option<SecretReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        name: String,
    },

    Rm {
        name: String,
    },
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Keygen { .. } => Scope::Host,
            Self::Store(_) => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    json: bool,
) -> Result<ExitCode> {
    match command {
        Command::Keygen { output } => keygen(&output, json),
        Command::Store(command) => {
            session::run(target, async |client| store(client, command, json).await).await
        }
    }
}

fn keygen(path: &Path, json: bool) -> Result<ExitCode> {
    HostKey::generate(path)?;
    output::show(json, &KeyCreated { path }, |out| {
        writeln!(out, "host key created on this machine: {}", path.display())
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn store(client: &Client, command: StoreCommand, json: bool) -> Result<ExitCode> {
    match command {
        StoreCommand::Put {
            name,
            expect,
            request,
        } => {
            SECRET_NAME.validate(&name)?;
            let health: Health = client.get(route::HEALTH).await?;
            if !health.managed_secret_key_configured {
                return Err(Error::unsupported(
                    "selected daemon requires --secret-key-file before accepting secrets",
                ));
            }

            if io::stdin().is_terminal() {
                return Err(Error::invalid(
                    "pipe the secret value to stdin; terminal input is refused to prevent echoing credentials",
                ));
            }

            let value = Value::read_from(io::stdin().lock())?;
            let request = request.announce("secret", json);
            let metadata = client
                .put_secret(&name, request, expect, value.expose())
                .await?;
            output::show(json, &metadata, |out| {
                writeln!(out, "{} {}", metadata.name, metadata.reference)
            })?;
        }
        StoreCommand::Ls => {
            let metadata: Vec<SecretMetadata> = client.get(route::SECRETS).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &metadata, |out| {
                writeln!(out, "{}NAME\tREFERENCE", ProjectNames::header(projects))?;
                for item in &metadata {
                    writeln!(
                        out,
                        "{}{}\t{}",
                        ProjectNames::cell(projects, item.project),
                        item.name,
                        item.reference
                    )?;
                }
                Ok(())
            })?;
        }
        StoreCommand::Inspect { name } => {
            let metadata: SecretMetadata = client
                .get(&route::secret(route::secret_name(&name)?))
                .await?;
            output::describe(json, &metadata)?;
        }
        StoreCommand::Rm { name } => {
            let metadata: SecretMetadata = client
                .post(
                    &route::secret_remove(route::secret_name(&name)?),
                    &serde_json::json!({}),
                )
                .await?;
            output::describe(json, &metadata)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn parse_bindings(values: Vec<String>) -> Result<SecretBindings> {
    let mut bindings = SecretBindings::new();
    for value in values {
        let (name, reference) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("--secret-env expects ENV=UUID:REVISION"))?;
        if bindings
            .insert(name.to_owned(), reference.parse()?)
            .is_some()
        {
            return Err(Error::invalid("duplicate secret environment name"));
        }
    }

    validate_secret_bindings(&bindings, &Default::default())?;
    Ok(bindings)
}
