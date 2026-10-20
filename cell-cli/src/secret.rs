//! Secret management selects the existing local or SSH daemon without printing values.

use std::{
    io::{self, IsTerminal, Write},
    path::PathBuf,
    process::ExitCode,
};

use cell::{
    client::Client,
    domain::RequestId,
    secrets::{HostKey, Metadata, Reference, Value},
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Create a host key on this machine. The protected parent directory must exist.
    Keygen {
        #[arg(long)]
        output: PathBuf,
    },
    /// Read exact bytes from stdin. Updates require --expect UUID:REVISION.
    Put {
        name: String,
        #[arg(long)]
        expect: Option<Reference>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// List names and current immutable references, never values.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect a name and its current immutable reference, never its value.
    Inspect { name: String },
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
            cell::secrets::validate_name(&name)?;
            let health: serde_json::Value = client.get("/v1/health").await?;
            if health
                .get("managed_secret_version")
                .and_then(serde_json::Value::as_u64)
                != Some(u64::from(cell::secrets::MANAGEMENT_VERSION))
            {
                return Err(io::Error::other(
                    "selected daemon does not support managed secrets; upgrade the daemon",
                ));
            }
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
            let request = request_id.unwrap_or_default();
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
            cell::secrets::validate_name(&name)?;
            let metadata: Metadata = client.get(&format!("/v1/secrets/{name}")).await?;
            crate::print_json(&metadata)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub fn parse_bindings(values: Vec<String>) -> io::Result<cell::secrets::Bindings> {
    let mut bindings = cell::secrets::Bindings::new();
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
    cell::secrets::validate_bindings(&bindings, &Default::default())?;
    Ok(bindings)
}

pub async fn require_environment_support(client: &Client) -> io::Result<()> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("secret_environment_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(cell::secrets::ENVIRONMENT_VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support managed secret environments in its current runtime mode",
        ));
    }
    Ok(())
}
