use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    SecretName,
    api::route,
    registry::{RegistryLogin, RegistryLogoutRequest},
};
use clap::Subcommand;

use crate::output::{Output, Table};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Use a username and a secret at a registry")]
    Login {
        registry: String,

        #[arg(long, help = "The username at the registry")]
        username: String,

        #[arg(
            long,
            help = "The secret of the project that holds the password or token"
        )]
        secret: SecretName,
    },

    #[command(about = "Forget the login at a registry")]
    Logout { registry: String },

    #[command(about = "List the logins")]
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
            output.line(
                &login,
                format_args!("logged in to {} as {}", login.registry, login.username),
            )?;
        }
        Command::Logout { registry } => {
            let login: RegistryLogin = client
                .post(route::REGISTRY_LOGOUT, &RegistryLogoutRequest { registry })
                .await?;
            output.line(&login, format_args!("logged out of {}", login.registry))?;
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
