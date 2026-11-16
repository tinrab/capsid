use std::{
    io::{self, IsTerminal, Write},
    path::PathBuf,
    process::ExitCode,
};

use cell::{
    client::Client,
    domain::{RequestId, SecretReference},
    secrets::{HostKey, Metadata, Value},
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    Keygen {
        #[arg(long)]
        output: PathBuf,
    },

    Put {
        name: String,
        #[arg(long)]
        expect: Option<SecretReference>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Ls {
        #[arg(long)]
        json: bool,
    },

    Inspect {
        name: String,
    },
}

pub fn keygen(output: PathBuf) -> io::Result<ExitCode> {
    HostKey::create(&output)?;
    writeln!(
        crate::output::stdout(),
        "host key created on this machine: {}",
        output.display()
    )?;
    Ok(ExitCode::SUCCESS)
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Keygen { output } => return keygen(output),
        Commands::Put {
            name,
            expect,
            request_id,
            json,
        } => {
            cell::domain::SECRET_NAME.validate(&name)?;
            let health: serde_json::Value = client.get("/v1/health").await?;
            if health
                .get("managed_secret_key_configured")
                .and_then(serde_json::Value::as_bool)
                != Some(true)
            {
                return Err(io::Error::other(
                    "selected daemon requires --secret-key-file before accepting secrets",
                ));
            }

            if io::stdin().is_terminal() {
                return Err(io::Error::other(
                    "pipe the secret value to stdin; terminal input is refused to prevent echoing credentials",
                ));
            }

            let value = Value::read_from(io::stdin().lock())?;
            let request = request_id.unwrap_or_else(RequestId::new);
            eprintln!("secret request {request}");
            let metadata = client.put_secret(&name, request, expect, &value).await?;
            if json {
                crate::print_json(&metadata)?;
            } else {
                writeln!(
                    crate::output::stdout(),
                    "{} {}",
                    metadata.name,
                    metadata.reference
                )?;
            }
        }
        Commands::Ls { json } => {
            let metadata: Vec<Metadata> = client.get("/v1/secrets").await?;
            if json {
                crate::print_json(&metadata)?;
            } else {
                for item in metadata {
                    writeln!(crate::output::stdout(), "{} {}", item.name, item.reference)?;
                }
            }
        }
        Commands::Inspect { name } => {
            cell::domain::SECRET_NAME.validate(&name)?;
            let metadata: Metadata = client.get(&format!("/v1/secrets/{name}")).await?;
            crate::print_json(&metadata)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub fn parse_bindings(values: Vec<String>) -> io::Result<cell::domain::SecretBindings> {
    let mut bindings = cell::domain::SecretBindings::new();
    for value in values {
        let (name, reference) = value
            .split_once('=')
            .ok_or_else(|| io::Error::other("--secret-env expects ENV=UUID:REVISION"))?;
        if bindings
            .insert(name.to_owned(), reference.parse()?)
            .is_some()
        {
            return Err(io::Error::other("duplicate secret environment name"));
        }
    }

    cell::domain::validate_secret_bindings(&bindings, &Default::default())?;
    Ok(bindings)
}
