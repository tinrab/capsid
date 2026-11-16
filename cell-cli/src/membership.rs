use std::{io::Write, path::PathBuf, process::ExitCode};

use cell::{
    cluster::{self, PendingRequest, RecoveryCertificate, proxy},
    error::Result,
};
use clap::Subcommand;

use crate::{cli::StateDirArgs, output, peer};

#[derive(Clone, Copy)]
pub(crate) enum Member {
    Worker,

    Proxy,
}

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

pub(crate) async fn run(member: Member, command: Command) -> Result<ExitCode> {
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
            match member {
                Member::Worker => {
                    cluster::join(&state_dir, &enrollment_file, config.as_ref()).await?
                }
                Member::Proxy => proxy::join(&state_dir, &enrollment_file, config.as_ref()).await?,
            }
        }
        Command::Probe(args) => match member {
            Member::Worker => cluster::probe(&args.state_dir).await?,
            Member::Proxy => proxy::probe(&args.state_dir).await?,
        },
        Command::Renew(args) => match member {
            Member::Worker => cluster::renew(&args.state_dir).await?,
            Member::Proxy => proxy::renew(&args.state_dir).await?,
        },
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
            let request = match member {
                Member::Worker => cluster::recovery_request(&state_dir, pending)?,
                Member::Proxy => proxy::recovery_request(&state_dir, pending)?,
            };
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
            match member {
                Member::Worker => cluster::recover(&state_dir, certificate).await?,
                Member::Proxy => proxy::recover(&state_dir, certificate).await?,
            }
        }
    };
    output::print_json(&info)?;
    Ok(ExitCode::SUCCESS)
}
