use std::{
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
};

use cell::{
    cluster::{self, peers},
    error::Result,
};
use clap::Subcommand;
use cell_model::cluster::Role;
use cell_model::api::route;

use crate::{
    cli::{Scope, StateDirArgs},
    membership::{self, Member},
    output, peer, session,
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
        state_dir: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    ConfigurePeer {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        config: PathBuf,
    },

    ActivatePeer {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long)]
        expected: cell_p2p::PeerId,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    BindPeer {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    PeerProof {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    JoinController {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        address: SocketAddr,
    },

    #[command(flatten)]
    Membership(membership::Command),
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
    context: Option<&str>,
    socket: Option<&Path>,
) -> Result<ExitCode> {
    match command {
        Command::Inspect => {
            session::run(context, socket, async |client| {
                let node: cell::node::Report = client.get(route::NODE).await?;
                output::print_json(&node)?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::Host(command) => host(command).await,
    }
}

async fn host(command: HostCommand) -> Result<ExitCode> {
    match command {
        HostCommand::Status(args) => {
            output::print_json(&cluster::agent::status(&args.state_dir)?)?;
        }
        HostCommand::Networking { state_dir, role } => {
            output::print_json(&peers::inspect(&state_dir, role).await?)?;
        }
        HostCommand::BindPeer { state_dir, role } => {
            output::print_json(&peers::bind(&state_dir, role).await?)?;
        }
        HostCommand::ConfigurePeer { state_dir, config } => {
            let config = peer::profile(&config).await?;
            output::print_json(&peers::configure_profile(&state_dir, &config)?)?;
        }
        HostCommand::ActivatePeer {
            state_dir,
            peer_state_dir,
            expected,
            role,
        } => {
            output::print_json(&peers::activate(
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
            output::print_json(&peers::replacement_proof(
                &state_dir,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::JoinController {
            state_dir,
            enrollment_file,
            address,
        } => {
            let member = cluster::join_controller(&state_dir, &enrollment_file, address).await?;
            writeln!(output::stdout(), "joined as controller member {member}")?;
        }
        HostCommand::Membership(command) => {
            return membership::run(Member::Worker, command).await;
        }
    }
    Ok(ExitCode::SUCCESS)
}
