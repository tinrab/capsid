use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_cluster as cluster;
use capsid_membership::credential_recovery::PendingRequest;
use capsid_cluster_protocol::RecoveryCertificate;
use capsid_error::Result;
use capsid_model::cluster::Role;
use clap::Subcommand;

use crate::{cli::StateDirArgs, output, peer};

#[derive(Subcommand)]
pub(crate) enum Command {
    Join {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        peer_config: Option<PathBuf>,
    },

    Probe(StateDirArgs),

    Renew(StateDirArgs),

    RecoveryRequest {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        output: PathBuf,

        #[arg(long)]
        replace_pending: bool,
    },

    Recover {
        #[arg(long)]
        state_dir: PathBuf,

        #[arg(long)]
        certificate: PathBuf,
    },
}

pub(crate) async fn run(command: Command, role: Role, json: bool) -> Result<ExitCode> {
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
            capsid_membership::join(&state_dir, &enrollment_file, config.as_ref(), role).await?
        }
        Command::Probe(args) => capsid_membership::probe(&args.state_dir, role).await?,
        Command::Renew(args) => capsid_membership::renew(&args.state_dir, role).await?,
        Command::RecoveryRequest {
            state_dir,
            output,
            replace_pending,
        } => {
            let file = output::JsonFile::create(&output)?;
            let pending = if replace_pending {
                PendingRequest::Replace
            } else {
                PendingRequest::Resume
            };
            let request = capsid_membership::credential_recovery::recovery_request(&state_dir, pending, role)?;
            file.publish(&request)?;
            writeln!(
                output::stdout(),
                "recovery request written: {}",
                output.display()
            )?;
            return Ok(ExitCode::SUCCESS);
        }
        Command::Recover {
            state_dir,
            certificate,
        } => {
            let certificate = RecoveryCertificate::read(&certificate)?;
            capsid_membership::credential_recovery::recover(&state_dir, certificate, role).await?
        }
    };
    output::describe(json, &info)?;
    Ok(ExitCode::SUCCESS)
}
