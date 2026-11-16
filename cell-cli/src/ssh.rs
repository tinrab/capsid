use std::{
    io,
    path::Path,
    process::{Command, ExitCode},
};

use cell::{
    client::ssh::{Endpoint, Framed},
    error::{Error, Result},
    versions,
};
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
            socket: context::DEFAULT_SOCKET.into(),
            remote_cell: "cell".into(),
            config: None,
        },
        (None, context) => {
            let selected = context::select(context, None)?;
            eprintln!("Host SSH using {}", selected.label());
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
    if args.protocol != versions::API {
        return Err(Error::unsupported(
            "unsupported SSH transport protocol; upgrade the client and remote helper together",
        ));
    }

    let socket = socket.unwrap_or(Path::new(context::DEFAULT_SOCKET));
    let mut stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "remote daemon socket {}: {error}; the SSH login must have socket access",
                    socket.display()
                ),
            )
        })?;
    let mut framed = Framed::new(tokio::io::stdin(), tokio::io::stdout());
    tokio::io::copy_bidirectional(&mut stream, &mut framed).await?;
    Ok(ExitCode::SUCCESS)
}
