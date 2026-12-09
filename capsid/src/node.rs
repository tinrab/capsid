use std::{io::Write, net::SocketAddr, path::PathBuf, process::ExitCode};

use capsid_cluster::{self as cluster, agent};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_membership::peers;
use capsid_model::{api::route, cluster::Role};
use capsid_p2p::PeerId;
use capsid_placement::node::Report;
use clap::Subcommand;
use serde::Serialize;

use crate::{
    cli::{Scope, StateDirArgs},
    membership,
    output::Output,
    peer, session,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect,

    #[command(flatten)]
    Host(HostCommand),
}

#[derive(Subcommand)]
pub(crate) enum HostCommand {
    Status(StateDirArgs),

    Networking {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    ConfigurePeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        config: PathBuf,
    },

    ActivatePeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long)]
        expected: PeerId,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    BindPeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    PeerProof {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    JoinController {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        address: SocketAddr,

        #[arg(
            long,
            help = "Where this controller's daemon will serve the network API; it is stored with the membership, and the daemon listens there unless its own `--api-listen` names another address"
        )]
        api_listen: Option<SocketAddr>,
    },

    #[command(flatten)]
    Membership(membership::Command),
}

#[derive(Serialize)]
struct Joined {
    member: u64,
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Inspect => Scope::Daemon,
            Self::Host(_) => Scope::Host,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    output: Output,
) -> Result<ExitCode> {
    match command {
        Command::Inspect => {
            session::run(target, async |client| {
                let node: Report = client.get(route::NODE).await?;
                output.describe(&node)?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::Host(command) => host(command, output).await,
    }
}

async fn host(command: HostCommand, output: Output) -> Result<ExitCode> {
    match command {
        HostCommand::Status(args) => {
            output.describe(&agent::status(&args.state_dir)?)?;
        }
        HostCommand::Networking { state_dir, role } => {
            output.describe(&peers::inspect(&state_dir, role).await?)?;
        }
        HostCommand::BindPeer { state_dir, role } => {
            output.describe(&peers::bind(&state_dir, role).await?)?;
        }
        HostCommand::ConfigurePeer { state_dir, config } => {
            let config = peer::profile(&config).await?;
            output.describe(&peers::configure_profile(&state_dir, &config)?)?;
        }
        HostCommand::ActivatePeer {
            state_dir,
            peer_state_dir,
            expected,
            role,
        } => {
            output.describe(&peers::activate(
                &state_dir,
                expected,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::PeerProof {
            state_dir,
            peer_state_dir,
            role,
        } => {
            output.describe(&peers::replacement_proof(
                &state_dir,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::JoinController {
            state_dir,
            enrollment_file,
            address,
            api_listen,
        } => {
            let member =
                cluster::join_controller(&state_dir, &enrollment_file, address, api_listen).await?;
            output.show(&Joined { member }, |out| {
                writeln!(out, "joined as controller member {member}")
            })?;
        }
        HostCommand::Membership(command) => {
            return membership::run(command, Role::Worker, output).await;
        }
    }
    Ok(ExitCode::SUCCESS)
}
