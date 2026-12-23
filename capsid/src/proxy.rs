use std::{net::SocketAddr, process::ExitCode};

use capsid_cluster_protocol::RelayConnectivity;
use capsid_error::{Error, Result};
use capsid_model::{PublishedPort, cluster::Role};
use capsid_proxy::{self as proxy, relay};
use clap::Subcommand;
use serde::Serialize;

use crate::{cli::StateDirArgs, membership, output::Output};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Relay connections between proxies and workers that can't reach each other")]
    Relay {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(
            long,
            requires = "advertise",
            conflicts_with = "libp2p_ingress",
            required_unless_present = "libp2p_ingress",
            help = "The address to take connections at"
        )]
        listen: Option<SocketAddr>,

        #[arg(
            long,
            requires = "listen",
            conflicts_with = "libp2p_ingress",
            help = "The address where other hosts reach the relay"
        )]
        advertise: Option<SocketAddr>,

        #[arg(long, help = "Take connections through libp2p instead")]
        libp2p_ingress: bool,
    },

    #[command(about = "Show the relay that runs from a state directory")]
    RelayStatus(StateDirArgs),

    #[command(about = "Give up the listeners of a proxy that stopped")]
    Release(StateDirArgs),

    #[command(about = "Publish a service's ports on this host")]
    Serve {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The service to publish")]
        service: String,

        #[arg(
            long = "publish",
            required = true,
            value_name = "[IPv4:]HOST_PORT:GUEST_PORT",
            help = "A port to publish; repeat for several"
        )]
        ports: Vec<PublishedPort>,
    },

    #[command(about = "Show the proxy that runs from a state directory")]
    Status(StateDirArgs),

    #[command(flatten)]
    Membership(membership::Command),
}

#[derive(Serialize)]
struct Released {
    released: bool,
}

pub(crate) async fn run(command: Command, output: Output) -> Result<ExitCode> {
    match command {
        Command::Relay {
            state,
            listen,
            advertise,
            libp2p_ingress,
        } => {
            let connectivity = match (listen, advertise, libp2p_ingress) {
                (Some(listen), Some(advertise), false) => {
                    RelayConnectivity::Tcp { listen, advertise }
                }
                (None, None, true) => RelayConnectivity::Libp2p,
                _ => {
                    return Err(Error::invalid(
                        "proxy data ingress must select TCP or libp2p",
                    ));
                }
            };
            capsid_host::raise_descriptor_limit()?;
            relay::serve(&state.state_dir, connectivity).await?;
        }
        Command::RelayStatus(args) => output.describe(&relay::status(&args.state_dir)?)?,
        Command::Release(args) => {
            proxy::release(&args.state_dir).await?;
            output.describe(&Released { released: true })?;
        }
        Command::Serve {
            state,
            service,
            ports,
        } => {
            capsid_host::raise_descriptor_limit()?;
            proxy::serve(&state.state_dir, service, ports).await?;
        }
        Command::Status(args) => output.describe(&proxy::status(&args.state_dir)?)?,
        Command::Membership(command) => return membership::run(command, Role::Proxy, output).await,
    }
    Ok(ExitCode::SUCCESS)
}
