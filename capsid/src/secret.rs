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
    cli::{RequestArgs, parse},
    output::{Output, Table},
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

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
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
            let request = request.announce("secret", output);
            let metadata = client
                .put_secret(&name, request, expect, value.expose())
                .await?;
            output.show(&metadata, |out| {
                writeln!(out, "{} {}", metadata.name, metadata.reference)
            })?;
        }
        Command::Ls => {
            let metadata: Vec<SecretMetadata> = client.get(route::SECRETS).await?;
            let mut table = Table::listing(client, "NAME\tREFERENCE").await?;
            for item in &metadata {
                table.project_row(
                    item.project,
                    format_args!("{}\t{}", item.name, item.reference),
                );
            }
            output.table(&metadata, table)?;
        }
        Command::Inspect { name } => {
            let inspection: SecretInspection = client
                .get(&route::secret(route::secret_name(&name)?))
                .await?;
            output.describe(&inspection)?;
        }
        Command::Rm { name } => {
            let metadata: SecretMetadata = client
                .post_empty(&route::secret_remove(route::secret_name(&name)?))
                .await?;
            output.describe(&metadata)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn parse_credentials(
    values: Vec<String>,
) -> Result<BTreeMap<String, CredentialBinding>> {
    parse::pairs("--credential", "NAME=ISSUER", values, |issuer| {
        Ok(CredentialBinding {
            issuer: issuer.to_owned(),
            environment: BTreeMap::new(),
        })
    })
}

pub(crate) fn parse_bindings(flag: &str, values: Vec<String>) -> Result<SecretBindings> {
    parse::pairs(flag, "NAME=SECRET", values, |binding| Ok(binding.parse()?))
}
