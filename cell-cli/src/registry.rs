//! Registry logins select a managed secret; the CLI never handles the password.

use std::{
    io::{self, Write},
    process::ExitCode,
};

use cell::{client::Client, store::RegistryLogin};
use clap::Subcommand;
use serde_json::{Value, json};

use crate::{output, print_json};

#[derive(Subcommand)]
pub enum Commands {
    /// Pull from REGISTRY as USERNAME, with the password in managed secret SECRET.
    Login {
        registry: String,
        #[arg(long)]
        username: String,
        #[arg(long)]
        secret: String,
    },
    /// Pull from REGISTRY anonymously again.
    Logout { registry: String },
    /// List registry logins, never passwords.
    Ls {
        #[arg(long)]
        json: bool,
    },
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Login {
            registry,
            username,
            secret,
        } => {
            let login: RegistryLogin = client
                .post(
                    "/v1/registry-logins",
                    &RegistryLogin {
                        registry,
                        username,
                        secret,
                    },
                )
                .await?;
            writeln!(
                output::stdout(),
                "logged in to {} as {}",
                login.registry,
                login.username
            )?;
        }
        Commands::Logout { registry } => {
            let result: Value = client
                .post(
                    "/v1/registry-logins/remove",
                    &json!({ "registry": registry }),
                )
                .await?;
            if result["removed"] != Value::Bool(true) {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "no login for this registry",
                ));
            }
        }
        Commands::Ls { json } => {
            let logins: Vec<RegistryLogin> = client.get("/v1/registry-logins").await?;
            if json {
                print_json(&logins)?;
            } else {
                writeln!(output::stdout(), "REGISTRY\tUSERNAME\tSECRET")?;
                for login in logins {
                    writeln!(
                        output::stdout(),
                        "{}\t{}\t{}",
                        login.registry,
                        login.username,
                        login.secret
                    )?;
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}
