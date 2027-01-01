use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_core::len_u64;
use capsid_error::Result;
use capsid_host::secret::{MAX_SHARE_TEXT, SealingKey};
use capsid_model::{
    api::route,
    keyring::{Added, SealKind, SealRequest, Status, UnsealRequest},
};
use clap::{Args, Subcommand};

use crate::{cli::Scope, output::Output, piped, session};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Write a new seal file on this machine, for `capsid daemon --seal-file`")]
    Keygen {
        #[arg(long = "output", help = "The file to write")]
        file: PathBuf,
    },

    #[command(flatten)]
    Daemon(DaemonCommand),
}

#[derive(Subcommand)]
pub(crate) enum DaemonCommand {
    #[command(about = "Show the keyring's term and seals")]
    Inspect,

    #[command(
        about = "Create the keyring with a Shamir seal, for a cluster whose controllers have no seal file"
    )]
    Init(Split),

    #[command(
        about = "Read one Shamir share from stdin; the controller unseals once a threshold of shares arrived"
    )]
    Unseal,

    #[command(
        subcommand,
        about = "What opens the root key: a controller's seal file or Shamir shares"
    )]
    Seal(SealCommand),

    #[command(
        about = "Start a new keyring term; the leader reseals every project key under it in the background"
    )]
    Rotate,
}

#[derive(Subcommand)]
pub(crate) enum SealCommand {
    #[command(about = "Seal the keyring with the seal file of the controller that answers")]
    File,

    #[command(about = "Split the root key into new shares, replacing an earlier Shamir seal")]
    Shamir(Split),

    #[command(about = "Remove a kind of seal")]
    Rm { kind: SealKind },
}

#[derive(Args)]
pub(crate) struct Split {
    #[arg(long, help = "How many shares to make")]
    shares: u8,

    #[arg(long, help = "How many shares open the root key together")]
    threshold: u8,
}

impl Split {
    fn request(&self) -> SealRequest {
        SealRequest::Shamir {
            shares: self.shares,
            threshold: self.threshold,
        }
    }
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Keygen { .. } => Scope::Host,
            Self::Daemon(_) => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    output: Output,
) -> Result<ExitCode> {
    match command {
        Command::Keygen { file } => {
            SealingKey::generate(&file)?;
            output.written("seal file", &file)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Daemon(command) => {
            session::run(target, async |client| remote(client, command, output).await).await
        }
    }
}

async fn remote(client: &Client, command: DaemonCommand, output: Output) -> Result<ExitCode> {
    match command {
        DaemonCommand::Inspect => {
            let status: Status = client.get(route::KEYRING).await?;
            output.describe(&status)?;
        }
        DaemonCommand::Init(split) => {
            let added: Added = client.post(route::KEYRING_INIT, &split.request()).await?;
            output.describe(&added)?;
        }
        DaemonCommand::Unseal => {
            let share = piped::secret("the share", len_u64(MAX_SHARE_TEXT))?;
            let status: Status = client
                .post(
                    route::KEYRING_UNSEAL,
                    &UnsealRequest {
                        share: share.to_string(),
                    },
                )
                .await?;
            output.describe(&status)?;
        }
        DaemonCommand::Seal(SealCommand::File) => {
            let added: Added = client
                .post(route::KEYRING_SEALS, &SealRequest::File)
                .await?;
            output.describe(&added)?;
        }
        DaemonCommand::Seal(SealCommand::Shamir(split)) => {
            let added: Added = client.post(route::KEYRING_SEALS, &split.request()).await?;
            output.describe(&added)?;
        }
        DaemonCommand::Seal(SealCommand::Rm { kind }) => {
            let status: Status = client
                .post_empty(&route::keyring_seal_remove(kind.as_str()))
                .await?;
            output.describe(&status)?;
        }
        DaemonCommand::Rotate => {
            let status: Status = client.post_empty(route::KEYRING_ROTATE).await?;
            output.describe(&status)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
