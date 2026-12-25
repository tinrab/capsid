use std::{path::PathBuf, process::ExitCode};

use capsid_cluster_protocol::RecoveryCertificate;
use capsid_error::Result;
use capsid_identity::private_read;
use capsid_membership::credential_recovery::{self, PendingRequest};
use capsid_model::cluster::{Endpoint, Role};
use clap::Subcommand;

use crate::{
    cli::StateDirArgs,
    output::{JsonFile, Output},
    peer,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Join a cluster with the file `capsid cluster token` wrote")]
    Join {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The file `capsid cluster token` wrote")]
        enrollment_file: PathBuf,

        #[arg(long, help = "The file that sets this host's peer networking")]
        peer_config: Option<PathBuf>,
    },

    #[command(about = "Check this host's certificate with the controller")]
    Probe(StateDirArgs),

    #[command(about = "Renew this host's certificate now")]
    Renew(StateDirArgs),

    #[command(
        about = "Tell this host where the controllers are, after a restore or a rebuild moved them",
        long_about = "Tell this host where the controllers are, after a restore or a rebuild moved them.\n\nStop the daemon first. It hears of every later change from the controllers themselves."
    )]
    Controllers {
        #[arg(
            required = true,
            value_name = "HOST:PORT",
            help = "The address of a controller; repeat for several"
        )]
        controllers: Vec<Endpoint>,

        #[command(flatten)]
        state: StateDirArgs,
    },

    #[command(about = "Write a request for a new certificate, once the old one expired")]
    RecoveryRequest {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long = "output", help = "The file to write")]
        file: PathBuf,

        #[arg(long, help = "Make a new request, instead of the one that still waits")]
        replace_pending: bool,
    },

    #[command(about = "Take the certificate `capsid cluster recover` wrote")]
    Recover {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The file `capsid cluster recover` wrote")]
        certificate: PathBuf,
    },
}

pub(crate) async fn run(command: Command, role: Role, output: Output) -> Result<ExitCode> {
    let info = match command {
        Command::Join {
            state,
            enrollment_file,
            peer_config,
        } => {
            let config = match peer_config {
                Some(path) => Some(peer::profile(&path).await?),
                None => None,
            };
            capsid_membership::join(
                &state.state_dir,
                private_read(&enrollment_file)?,
                config.as_ref(),
                role,
            )
            .await?
        }
        Command::Probe(args) => capsid_membership::probe(&args.state_dir, role).await?,
        Command::Renew(args) => capsid_membership::renew(&args.state_dir, role).await?,
        Command::Controllers { controllers, state } => {
            capsid_membership::set_controllers(&state.state_dir, role, controllers)?
        }
        Command::RecoveryRequest {
            state,
            file: path,
            replace_pending,
        } => {
            let file = JsonFile::create(&path)?;
            let pending = if replace_pending {
                PendingRequest::Replace
            } else {
                PendingRequest::Resume
            };
            let request = credential_recovery::recovery_request(&state.state_dir, pending, role)?;
            file.publish(&request)?;
            output.written("recovery request", &path)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Recover { state, certificate } => {
            let certificate: RecoveryCertificate = private_read(&certificate)?;
            credential_recovery::recover(&state.state_dir, certificate, role).await?
        }
    };
    output.describe(&info)?;
    Ok(ExitCode::SUCCESS)
}
