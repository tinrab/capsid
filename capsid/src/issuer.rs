use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    api::route,
    issuer::{
        DEFAULT_LEASE_MS, DEFAULT_MAX_LIVE, Issuer, IssuerInspection, IssuerSpec, PostgresIssuer,
        PutIssuer,
    },
};
use clap::Subcommand;

use crate::{
    output,
    project::{self, ProjectNames},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    // Creates or changes a PostgreSQL issuer, which makes a database user for
    // each attempt that binds it and drops the user when the attempt ends.
    Put {
        name: String,

        // A secret whose value is postgres://USER:PASSWORD@HOST:PORT/DATABASE
        // for a role with CREATEROLE.
        #[arg(long)]
        admin_secret: String,

        // An existing role each user joins; repeat for several.
        #[arg(long = "role")]
        roles: Vec<String>,

        // How long a user is valid unless renewed while its attempt runs.
        #[arg(long, default_value_t = DEFAULT_LEASE_MS)]
        lease_ms: u64,

        // The most users the issuer has at once.
        #[arg(long, default_value_t = DEFAULT_MAX_LIVE)]
        max_live: u16,

        // HOST:PORT for the URL guests get, when they reach the database at
        // another address than the admin URL's.
        #[arg(long)]
        guest_address: Option<String>,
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
            admin_secret,
            roles,
            lease_ms,
            max_live,
            guest_address,
        } => {
            let spec = IssuerSpec::Postgres(PostgresIssuer {
                admin_secret,
                roles,
                lease_ms,
                max_live,
                guest_address,
            });
            spec.validate()?;
            let issuer: Issuer = client
                .post(
                    &route::issuer(route::issuer_name(&name)?),
                    &PutIssuer { spec },
                )
                .await?;
            output::describe(json, &issuer)?;
        }
        Command::Ls => {
            let issuers: Vec<Issuer> = client.get(route::ISSUERS).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &issuers, |out| {
                writeln!(
                    out,
                    "{}NAME\tKIND\tADMIN SECRET\tLEASE MS",
                    ProjectNames::header(projects)
                )?;
                for issuer in &issuers {
                    writeln!(
                        out,
                        "{}{}\t{}\t{}\t{}",
                        ProjectNames::cell(projects, issuer.project),
                        issuer.name,
                        issuer.spec.kind(),
                        issuer.spec.admin_secret(),
                        issuer.spec.lease_ms()
                    )?;
                }
                Ok(())
            })?;
        }
        Command::Inspect { name } => {
            let inspection: IssuerInspection = client
                .get(&route::issuer(route::issuer_name(&name)?))
                .await?;
            output::describe(json, &inspection)?;
        }
        Command::Rm { name } => {
            let issuer: Issuer = client
                .post(
                    &route::issuer_remove(route::issuer_name(&name)?),
                    &serde_json::json!({}),
                )
                .await?;
            output::describe(json, &issuer)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
