use std::{path::PathBuf, process::ExitCode};

use capsid_cluster_protocol::RecoveryCertificate;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::private_read;
use capsid_membership::credential_recovery::{self, PendingRequest};
use capsid_model::cluster::Role;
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
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        peer_config: Option<PathBuf>,
    },

    #[command(about = "Check this host's certificate with the controller")]
    Probe(StateDirArgs),

    #[command(about = "Renew this host's certificate now")]
    Renew(StateDirArgs),

    #[command(about = "Write a request for a new certificate, once the old one expired")]
    RecoveryRequest {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long = "output")]
        file: PathBuf,

        #[arg(long)]
        replace_pending: bool,
    },

    #[command(about = "Take the certificate `capsid cluster recover` wrote")]
    Recover {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        certificate: PathBuf,
    },
}

pub(crate) async fn run(command: Command, role: Role, output: Output) -> Result<ExitCode> {
    let info = match command {
        Command::Join {
            state_dir,
            enrollment_file,
            peer_config,
        } => {
            let config = match peer_config {
                Some(path) => Some(peer::profile(&path).await?),
                None => None,
            };
            capsid_membership::join(
                &state_dir,
                private_read(&enrollment_file)?,
                config.as_ref(),
                role,
            )
            .await?
        }
        Command::Probe(args) => capsid_membership::probe(&args.state_dir, role).await?,
        Command::Renew(args) => capsid_membership::renew(&args.state_dir, role).await?,
        Command::RecoveryRequest {
            state_dir,
            file: path,
            replace_pending,
        } => {
            let file = JsonFile::create(&path)?;
            let pending = if replace_pending {
                PendingRequest::Replace
            } else {
                PendingRequest::Resume
            };
            let request = credential_recovery::recovery_request(&state_dir, pending, role)?;
            file.publish(&request)?;
            output.written("recovery request", &path)?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Recover {
            state_dir,
            certificate,
        } => {
            let certificate: RecoveryCertificate = private_read(&certificate)?;
            credential_recovery::recover(&state_dir, certificate, role).await?
        }
    };
    output.describe(&info)?;
    Ok(ExitCode::SUCCESS)
}
