use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::api::{RegistryLogin, RegistryLogout, RegistryLogoutRequest, route};
use clap::Subcommand;

use crate::output::{Output, Table};

#[derive(Subcommand)]
pub(crate) enum Command {
    Login {
        registry: String,

        #[arg(long)]
        username: String,

        #[arg(long)]
        secret: String,
    },

    Logout {
        registry: String,
    },

    Ls,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Login {
            registry,
            username,
            secret,
        } => {
            let login: RegistryLogin = client
                .post(
                    route::REGISTRY_LOGINS,
                    &RegistryLogin {
                        registry,
                        username,
                        secret,
                    },
                )
                .await?;
            output.show(&login, |out| {
                writeln!(out, "logged in to {} as {}", login.registry, login.username)
            })?;
        }
        Command::Logout { registry } => {
            let logout: RegistryLogout = client
                .post(route::REGISTRY_LOGOUT, &RegistryLogoutRequest { registry })
                .await?;
            if !logout.removed {
                return Err(Error::not_found("no login for this registry"));
            }
        }
        Command::Ls => {
            let logins: Vec<RegistryLogin> = client.get(route::REGISTRY_LOGINS).await?;
            let mut table = Table::new("REGISTRY\tUSERNAME\tSECRET");
            for login in &logins {
                table.row(format_args!(
                    "{}\t{}\t{}",
                    login.registry, login.username, login.secret
                ));
            }

            output.table(&logins, table)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
