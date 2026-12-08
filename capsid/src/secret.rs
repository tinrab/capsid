use std::{
    collections::BTreeMap,
    io::{self, IsTerminal, Write},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_model::{
    SECRET_NAME, SecretBindings, SecretReference,
    api::{Health, SecretInspection, SecretMetadata, route},
};
use capsid_protocol::secrets::CredentialBinding;
use clap::Subcommand;

use crate::{
    cli::RequestArgs,
    output,
    project::{self, ProjectNames},
};

#[derive(Subcommand)]
pub(crate) enum Command {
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

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Put {
            name,
            expect,
            request,
        } => {
            SECRET_NAME.validate(&name)?;
            let health: Health = client.get(route::HEALTH).await?;
            if health.keyring_sealed {
                return Err(Error::busy(
                    "the cluster's keyring is sealed; see capsid cluster keyring",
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
        Command::Ls => {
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
        Command::Inspect { name } => {
            let inspection: SecretInspection = client
                .get(&route::secret(route::secret_name(&name)?))
                .await?;
            output::describe(json, &inspection)?;
        }
        Command::Rm { name } => {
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

pub(crate) fn parse_credentials(
    values: Vec<String>,
) -> Result<BTreeMap<String, CredentialBinding>> {
    let mut credentials = BTreeMap::new();
    for value in values {
        let (name, issuer) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("--credential expects NAME=ISSUER"))?;
        let binding = CredentialBinding {
            issuer: issuer.to_owned(),
            environment: BTreeMap::new(),
        };
        if credentials.insert(name.to_owned(), binding).is_some() {
            return Err(Error::invalid(format!("--credential names {name} twice")));
        }
    }
    Ok(credentials)
}

pub(crate) fn parse_bindings(flag: &str, values: Vec<String>) -> Result<SecretBindings> {
    let mut bindings = SecretBindings::new();
    for value in values {
        let (name, binding) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid(format!("{flag} expects NAME=SECRET")))?;
        if bindings.insert(name.to_owned(), binding.parse()?).is_some() {
            return Err(Error::invalid(format!("{flag} names {name} twice")));
        }
    }
    Ok(bindings)
}
