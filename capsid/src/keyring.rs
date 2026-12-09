use std::{
    io::{self, IsTerminal, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_host::secret::{MAX_SHARE_TEXT, SealingKey};
use capsid_model::{
    api::route,
    keyring::{Added, SealKind, SealRequest, Status, UnsealRequest},
};
use clap::{Args, Subcommand};
use serde::Serialize;
use zeroize::Zeroizing;

use crate::{cli::Scope, output::Output, session};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Writes a new seal file on this machine, for `capsid daemon --seal-file`")]
    Keygen {
        #[arg(long = "output")]
        file: PathBuf,
    },

    #[command(flatten)]
    Daemon(DaemonCommand),
}

#[derive(Subcommand)]
pub(crate) enum DaemonCommand {
    Inspect,

    #[command(
        about = "Creates the keyring with a Shamir seal, for a cluster whose controllers have no seal file"
    )]
    Init(Split),

    #[command(
        about = "Reads one Shamir share from stdin; the controller unseals once a threshold of shares arrived"
    )]
    Unseal,

    #[command(subcommand)]
    Seal(SealCommand),

    #[command(
        about = "Starts a new keyring term; the leader reseals every project key under it in the background"
    )]
    Rotate,
}

#[derive(Subcommand)]
pub(crate) enum SealCommand {
    #[command(about = "Seals the keyring with the seal file of the controller that answers")]
    File,

    #[command(about = "Splits the root key into new shares, replacing an earlier Shamir seal")]
    Shamir(Split),

    Rm {
        kind: SealKind,
    },
}

#[derive(Args)]
pub(crate) struct Split {
    #[arg(long)]
    shares: u8,

    #[arg(long)]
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

#[derive(Serialize)]
struct KeyCreated<'a> {
    path: &'a Path,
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
        Command::Keygen { file } => keygen(&file, output),
        Command::Daemon(command) => {
            session::run(target, async |client| remote(client, command, output).await).await
        }
    }
}

fn keygen(path: &Path, output: Output) -> Result<ExitCode> {
    SealingKey::generate(path)?;
    output.show(&KeyCreated { path }, |out| {
        writeln!(out, "seal file created on this machine: {}", path.display())
    })?;
    Ok(ExitCode::SUCCESS)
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
            let share = read_share()?;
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

fn read_share() -> Result<Zeroizing<String>> {
    if io::stdin().is_terminal() {
        return Err(Error::invalid(
            "pipe the share to stdin; terminal input is refused to prevent echoing it",
        ));
    }

    // One byte over the limit, so that an oversized share reaches the
    // controller's check instead of being cut short here.
    let mut share = Zeroizing::new(String::new());
    io::stdin()
        .lock()
        .take(len_u64(MAX_SHARE_TEXT) + 1)
        .read_to_string(&mut share)?;
    Ok(share)
}
