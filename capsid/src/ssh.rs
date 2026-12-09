use std::{
    path::Path,
    process::{Command, ExitCode},
};

use capsid_client::{DEFAULT_SOCKET, ssh::Endpoint};
use capsid_error::{Error, Result};
use capsid_host::net::Framed;
use capsid_model::api;
use clap::Args;

use crate::{context, exit};

const SCHEME: &str = "ssh://";

#[derive(Args)]
pub(crate) struct SshArgs {
    destination: Option<String>,

    #[arg(last = true)]
    argv: Vec<String>,
}

#[derive(Args)]
pub(crate) struct TransportArgs {
    #[arg(long)]
    protocol: u32,
}

pub(crate) fn run(args: SshArgs, context: Option<&str>) -> Result<ExitCode> {
    let endpoint = match (args.destination, context) {
        (Some(_), Some(_)) => {
            return Err(Error::invalid(
                "choose either an SSH destination or --context, not both",
            ));
        }
        (Some(destination), None) => Endpoint {
            destination: if destination.starts_with(SCHEME) {
                destination
            } else {
                format!("{SCHEME}{destination}")
            },
            socket: DEFAULT_SOCKET.into(),
            remote_capsid: "capsid".into(),
            config: None,
        },
        (None, context) => {
            let selected = context::select(context, None)?;
            eprintln!("host SSH using {}", selected.label());
            let context::Endpoint::Ssh { endpoint } = selected.endpoint else {
                return Err(Error::invalid(
                    "host SSH requires an explicit destination or an SSH context",
                ));
            };
            endpoint
        }
    };
    endpoint.validate()?;
    let mut command = Command::new("ssh");
    if let Some(config) = endpoint.config {
        command.arg("-F").arg(config);
    }

    let status = command
        .arg("--")
        .arg(endpoint.destination)
        .args(args.argv)
        .status()?;
    Ok(exit::status(status))
}

// The remote end of an SSH context: relays framed stdin and stdout to the
// local daemon socket.
pub(crate) async fn transport(args: TransportArgs, socket: Option<&Path>) -> Result<ExitCode> {
    if args.protocol != api::VERSION {
        return Err(Error::unsupported(
            "unsupported SSH transport protocol; upgrade the client and remote helper together",
        ));
    }

    let socket = socket.unwrap_or(Path::new(DEFAULT_SOCKET));
    let mut stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|error| {
            let error = Error::from(error);
            Error::failure(
                error.category(),
                format!(
                    "remote daemon socket {}; the SSH login must have socket access",
                    socket.display()
                ),
            )
            .with_source(error)
        })?;
    let mut framed = Framed::new(tokio::io::stdin(), tokio::io::stdout());
    tokio::io::copy_bidirectional(&mut stream, &mut framed).await?;
    Ok(ExitCode::SUCCESS)
}
