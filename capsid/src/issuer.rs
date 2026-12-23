use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    Name, SecretName, Validate,
    api::route,
    issuer::{
        DEFAULT_LEASE_MS, DEFAULT_MAX_LIVE, Issuer, IssuerInspection, IssuerKind, IssuerSpec,
        PutIssuerRequest,
    },
};
use clap::Subcommand;

use crate::{
    cli::parse,
    output::{Output, Table, span},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create or change a PostgreSQL issuer, which makes a database user for each attempt that binds it and drops the user when the attempt ends"
    )]
    Put {
        name: Name,

        #[arg(
            long,
            help = "A secret whose value is postgres://USER:PASSWORD@HOST:PORT/DATABASE for a role with CREATEROLE"
        )]
        admin_secret: SecretName,

        #[arg(
            long = "role",
            help = "An existing role each user joins; repeat for several"
        )]
        roles: Vec<String>,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long a user is valid unless renewed while its attempt runs, such as 30m; an hour by default"
        )]
        lease: Option<Duration>,

        #[arg(long, default_value_t = DEFAULT_MAX_LIVE, help = "The most users the issuer has at once")]
        max_live: u16,

        #[arg(
            long,
            help = "HOST:PORT for the URL guests get, when they reach the database at another address than the admin URL's"
        )]
        guest_address: Option<String>,
    },

    #[command(about = "List the issuers")]
    Ls,

    #[command(about = "Show an issuer")]
    Inspect { name: Name },

    #[command(about = "Remove an issuer")]
    Rm { name: Name },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Put {
            name,
            admin_secret,
            roles,
            lease,
            max_live,
            guest_address,
        } => {
            let spec = IssuerSpec {
                kind: IssuerKind::Postgres,
                admin_secret,
                roles,
                lease_ms: lease.map_or(DEFAULT_LEASE_MS, millis),
                max_live,
                guest_address,
            };
            spec.validate()?;
            let issuer: Issuer = client
                .post(&route::issuer(&name), &PutIssuerRequest { spec })
                .await?;
            output.line(&issuer, &issuer.name)?;
        }
        Command::Ls => {
            let issuers: Vec<Issuer> = client.get(route::ISSUERS).await?;
            let mut table = Table::listing(client, "NAME\tKIND\tADMIN SECRET\tLEASE").await?;
            for issuer in &issuers {
                table.project_row(
                    issuer.project,
                    format_args!(
                        "{}\t{}\t{}\t{}",
                        issuer.name,
                        issuer.spec.kind,
                        issuer.spec.admin_secret,
                        span(issuer.spec.lease_ms)
                    ),
                );
            }

            output.table(&issuers, table)?;
        }
        Command::Inspect { name } => {
            let inspection: IssuerInspection = client.get(&route::issuer(&name)).await?;
            output.describe(&inspection)?;
        }
        Command::Rm { name } => {
            let issuer: Issuer = client.post_empty(&route::issuer_remove(&name)).await?;
            output.line(&issuer, &issuer.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
