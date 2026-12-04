use std::{net::SocketAddr, path::PathBuf, process::ExitCode};

use capsid::cluster::proxy::{self, relay};
use capsid_error::{Error, Result};
use capsid_model::{PublishedPort, cluster::Role};
use clap::Subcommand;
use serde::Serialize;

use crate::{cli::StateDirArgs, membership, output};

#[derive(Subcommand)]
pub(crate) enum Command {
    Relay {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(
            long,
            requires = "advertise",
            conflicts_with = "libp2p_ingress",
            required_unless_present = "libp2p_ingress"
        )]
        listen: Option<SocketAddr>,

        #[arg(long, requires = "listen", conflicts_with = "libp2p_ingress")]
        advertise: Option<SocketAddr>,

        #[arg(long)]
        libp2p_ingress: bool,
    },

    RelayStatus(StateDirArgs),

    Release(StateDirArgs),

    Serve {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        service: String,

        #[arg(long = "publish", required = true)]
        ports: Vec<PublishedPort>,
    },

    Status(StateDirArgs),

    #[command(flatten)]
    Membership(membership::Command),
}

#[derive(Serialize)]
struct Released {
    released: bool,
}

pub(crate) async fn run(command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Relay {
            state_dir,
            listen,
            advertise,
            libp2p_ingress,
        } => {
            let connectivity = match (listen, advertise, libp2p_ingress) {
                (Some(listen), Some(advertise), false) => {
                    capsid_cluster_protocol::RelayConnectivity::Tcp { listen, advertise }
                }
                (None, None, true) => capsid_cluster_protocol::RelayConnectivity::Libp2p,
                _ => {
                    return Err(Error::invalid(
                        "proxy data ingress must select TCP or libp2p",
                    ));
                }
            };
            relay::serve(&state_dir, connectivity).await?;
        }
        Command::RelayStatus(args) => output::describe(json, &relay::status(&args.state_dir)?)?,
        Command::Release(args) => {
            proxy::release(&args.state_dir).await?;
            output::describe(json, &Released { released: true })?;
        }
        Command::Serve {
            state_dir,
            service,
            ports,
        } => proxy::serve(&state_dir, service, ports).await?,
        Command::Status(args) => output::describe(json, &proxy::status(&args.state_dir)?)?,
        Command::Membership(command) => return membership::run(command, Role::Proxy, json).await,
    }
    Ok(ExitCode::SUCCESS)
}
