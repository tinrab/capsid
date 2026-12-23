use std::{collections::BTreeMap, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::secret::Value;
use capsid_model::{
    SecretBindings, SecretName, SecretReference,
    api::{Health, SecretInspection, SecretMetadata, SecretShareRequest, route},
};
use capsid_protocol::secrets::CredentialBinding;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, parse},
    dataset::Audience,
    output::{Output, Table},
    piped,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create or change a secret from standard input")]
    Put {
        name: SecretName,

        #[arg(long, help = "Change the secret only while it is at this revision")]
        expect: Option<SecretReference>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the secrets, without their values")]
    Ls,

    #[command(about = "Show a secret, without its value")]
    Inspect { name: SecretName },

    #[command(about = "Remove a secret")]
    Rm { name: SecretName },

    #[command(
        about = "Let the projects below bind a secret by its name, or no longer; any code they run that binds it reads its value"
    )]
    Share {
        name: SecretName,

        #[arg(
            long,
            value_enum,
            help = "Who may bind the secret beside its own project"
        )]
        with: Audience,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Put {
            name,
            expect,
            request,
        } => {
            let health: Health = client.get(route::HEALTH).await?;
            if health.keyring_sealed {
                return Err(Error::busy(
                    "the cluster's keyring is sealed; see `capsid keyring`",
                ));
            }

            let value = Value::read_from(piped::stdin("the secret value")?)?;
            let request = request.announce("secret change", output);
            let metadata = client
                .put_secret(&name, request, expect, value.expose())
                .await?;
            output.line(
                &metadata,
                format_args!("{}\t{}", metadata.name, metadata.reference),
            )?;
        }
        Command::Ls => {
            let metadata: Vec<SecretMetadata> = client.get(route::SECRETS).await?;
            let mut table = Table::listing(client, "NAME\tREFERENCE\tSHARED").await?;
            for item in &metadata {
                table.project_row(
                    item.project,
                    format_args!("{}\t{}\t{}", item.name, item.reference, item.shared),
                );
            }

            output.table(&metadata, table)?;
        }
        Command::Inspect { name } => {
            let inspection: SecretInspection = client.get(&route::secret(&name)).await?;
            output.describe(&inspection)?;
        }
        Command::Rm { name } => {
            let metadata: SecretMetadata = client.post_empty(&route::secret_remove(&name)).await?;
            output.line(&metadata, &metadata.name)?;
        }
        Command::Share { name, with } => {
            let request = SecretShareRequest {
                shared: with == Audience::Subtree,
            };
            let metadata: SecretMetadata =
                client.post(&route::secret_share(&name), &request).await?;
            output.line(&metadata, &metadata.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn parse_credentials(
    values: Vec<String>,
) -> Result<BTreeMap<String, CredentialBinding>> {
    parse::pairs("--credential", "NAME=ISSUER", values, |issuer| {
        Ok(CredentialBinding {
            issuer: issuer.parse()?,
            environment: BTreeMap::new(),
        })
    })
}

pub(crate) fn parse_bindings(flag: &str, values: Vec<String>) -> Result<SecretBindings> {
    parse::pairs(flag, "NAME=SECRET", values, |binding| Ok(binding.parse()?))
}
