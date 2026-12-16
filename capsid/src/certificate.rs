use std::{fs, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Validate as _,
    api::route,
    certificate::{AcmeAccount, AcmeSpec, Binding, Certificate},
    time::UnixMillis,
};
use clap::{Args, Subcommand};

use crate::output::{Output, Table};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(subcommand, about = "The cluster's account with the ACME CA")]
    Acme(AcmeCommand),

    #[command(about = "Lists the certificates of route hosts that edges serve")]
    Ls,

    Inspect {
        host: String,
    },
}

#[derive(Subcommand)]
pub(crate) enum AcmeCommand {
    #[command(
        about = "Sets the ACME CA the leader gets edge certificates from; edges started with --edge-acme serve them"
    )]
    Set(SetArgs),

    Inspect,

    #[command(
        about = "Removes the account; certificates already issued are served until they expire"
    )]
    Rm,
}

#[derive(Args)]
pub(crate) struct SetArgs {
    #[arg(
        long,
        help = "The CA's directory URL, such as https://acme-v02.api.letsencrypt.org/directory"
    )]
    directory: String,

    #[arg(
        long,
        help = "An email address the CA may write to about the certificates"
    )]
    contact: String,

    #[arg(long, help = "Agrees to the CA's terms of service")]
    agree_terms: bool,

    #[arg(
        long,
        requires = "eab_hmac_key",
        help = "The key ID of an external account binding, which some CAs ask for"
    )]
    eab_key_id: Option<String>,

    #[arg(
        long,
        requires = "eab_key_id",
        env = "CAPSID_EAB_HMAC_KEY",
        hide_env_values = true,
        help = "The HMAC key of the external account binding, in base64url"
    )]
    eab_hmac_key: Option<String>,

    #[arg(
        long,
        help = "A PEM file of roots that the directory's HTTPS certificate chains to, for a private CA"
    )]
    roots: Option<PathBuf>,
}

impl SetArgs {
    fn spec(self) -> Result<AcmeSpec> {
        let roots = self
            .roots
            .map(|path| {
                fs::read_to_string(&path).map_err(|error| {
                    Error::invalid(format!("{} can't be read", path.display())).with_source(error)
                })
            })
            .transpose()?;
        let spec = AcmeSpec {
            directory: self.directory,
            contact: self.contact,
            agree_terms: self.agree_terms,
            binding: self
                .eab_key_id
                .zip(self.eab_hmac_key)
                .map(|(key_id, hmac_key)| Binding { key_id, hmac_key }),
            roots,
        };
        spec.validate()?;
        Ok(spec)
    }
}

fn when(at: Option<UnixMillis>) -> String {
    at.map_or_else(|| "-".to_owned(), UnixMillis::timestamp)
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Acme(AcmeCommand::Set(args)) => {
            let account: AcmeAccount = client.post(route::ACME_ACCOUNT, &args.spec()?).await?;
            output.describe(&account)?;
        }
        Command::Acme(AcmeCommand::Inspect) => {
            let account: AcmeAccount = client.get(route::ACME_ACCOUNT).await?;
            output.describe(&account)?;
        }
        Command::Acme(AcmeCommand::Rm) => {
            let removed: AcmeAccount = client.post_empty(route::ACME_ACCOUNT_REMOVE).await?;
            output.describe(&removed)?;
        }
        Command::Ls => {
            let certificates: Vec<Certificate> = client.get(route::CERTIFICATES).await?;
            let mut table = Table::new("HOST\tSTATE\tNOT AFTER\tRENEW AT\tERROR");
            for certificate in &certificates {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    certificate.host,
                    certificate.state,
                    when(certificate.not_after),
                    when(certificate.renew_at),
                    certificate.error.as_deref().unwrap_or("-")
                ));
            }

            output.table(&certificates, table)?;
        }
        Command::Inspect { host } => {
            let certificate: Certificate = client.get(&route::certificate(&host)).await?;
            output.describe(&certificate)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
