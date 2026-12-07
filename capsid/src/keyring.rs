use std::{
    io::{self, IsTerminal, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::secret::SealingKey;
use capsid_model::{
    api::route,
    keyring::{Added, SealKind, SealRequest, Status, UnsealRequest},
};
use clap::{Args, Subcommand};
use serde::Serialize;
use zeroize::Zeroizing;

use crate::{cli::Scope, output, session};

// A share is two hex digits for its index and two per key byte.
const MAX_SHARE_BYTES: u64 = 1024;

#[derive(Subcommand)]
pub(crate) enum Command {
    // Writes a new seal file on this machine, for `capsid daemon --seal-file`.
    Keygen {
        #[arg(long)]
        output: PathBuf,
    },

    Inspect,

    // Creates the keyring with a Shamir seal, for a cluster whose
    // controllers have no seal file.
    Init(Split),

    // Reads one Shamir share from stdin; the controller unseals once a
    // threshold of shares arrived.
    Unseal,

    #[command(subcommand)]
    Seal(SealCommand),

    // Starts a new keyring term; the leader reseals every project key under
    // it in the background.
    Rotate,
}

#[derive(Subcommand)]
pub(crate) enum SealCommand {
    // Seals the keyring with the seal file of the controller that answers.
    File,

    // Splits the root key into new shares, replacing an earlier Shamir seal.
    Shamir(Split),

    Rm {
        #[arg(value_parser = parse_kind)]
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

fn parse_kind(name: &str) -> std::result::Result<SealKind, String> {
    SealKind::from_name(name).ok_or_else(|| format!("unknown seal kind {name}; use file or shamir"))
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Keygen { .. } => Scope::Host,
            _ => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    json: bool,
) -> Result<ExitCode> {
    if let Command::Keygen { output } = &command {
        return keygen(output, json);
    }

    session::run(target, async |client| remote(client, command, json).await).await
}

fn keygen(path: &Path, json: bool) -> Result<ExitCode> {
    SealingKey::generate(path)?;
    output::show(json, &KeyCreated { path }, |out| {
        writeln!(out, "seal file created on this machine: {}", path.display())
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn remote(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Keygen { .. } => return Err(Error::internal("keygen runs on the host")),
        Command::Inspect => {
            let status: Status = client.get(route::KEYRING).await?;
            show_status(json, &status)?;
        }
        Command::Init(split) => {
            let added: Added = client.post(route::KEYRING_INIT, &split.request()).await?;
            show_added(json, &added, split.threshold)?;
        }
        Command::Unseal => {
            let share = read_share()?;
            let status: Status = client
                .post(
                    route::KEYRING_UNSEAL,
                    &UnsealRequest {
                        share: share.to_string(),
                    },
                )
                .await?;
            show_status(json, &status)?;
        }
        Command::Seal(SealCommand::File) => {
            let added: Added = client.post(route::KEYRING_SEALS, &SealRequest::File).await?;
            show_added(json, &added, 0)?;
        }
        Command::Seal(SealCommand::Shamir(split)) => {
            let added: Added = client
                .post(route::KEYRING_SEALS, &split.request())
                .await?;
            show_added(json, &added, split.threshold)?;
        }
        Command::Seal(SealCommand::Rm { kind }) => {
            let status: Status = client
                .post(
                    &route::keyring_seal_remove(kind.as_str()),
                    &serde_json::json!({}),
                )
                .await?;
            show_status(json, &status)?;
        }
        Command::Rotate => {
            let status: Status = client
                .post(route::KEYRING_ROTATE, &serde_json::json!({}))
                .await?;
            show_status(json, &status)?;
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

    let mut share = Zeroizing::new(String::new());
    io::stdin()
        .lock()
        .take(MAX_SHARE_BYTES)
        .read_to_string(&mut share)?;
    Ok(Zeroizing::new(share.trim().to_owned()))
}

fn show_added(json: bool, added: &Added, threshold: u8) -> io::Result<()> {
    output::show(json, added, |out| {
        if added.shares.is_empty() {
            return writeln!(out, "sealed the keyring with the {} seal", added.kind.as_str());
        }

        writeln!(
            out,
            "keep each share apart; any {threshold} of these {} unseal the keyring, and they are not shown again:",
            added.shares.len()
        )?;
        for share in &added.shares {
            writeln!(out, "{share}")?;
        }
        Ok(())
    })
}

fn show_status(json: bool, status: &Status) -> io::Result<()> {
    output::show(json, status, |out| {
        if status.terms.is_empty() {
            return writeln!(out, "the cluster has no keyring");
        }

        let state = match (status.sealed, status.shares_held) {
            (false, _) => "unsealed".to_owned(),
            (true, 0) => "sealed".to_owned(),
            (true, held) => format!("sealed, {held} shares entered"),
        };
        writeln!(out, "STATE\t{state}")?;
        for seal in &status.seals {
            match (seal.threshold, seal.shares) {
                (Some(threshold), Some(shares)) => writeln!(
                    out,
                    "SEAL\t{} ({threshold} of {shares})",
                    seal.kind.as_str()
                )?,
                _ => writeln!(out, "SEAL\t{}", seal.kind.as_str())?,
            }
        }
        for term in &status.terms {
            writeln!(
                out,
                "TERM\t{}\t{} project keys",
                term.number, term.project_keys
            )?;
        }
        writeln!(out, "REWRAP\t{} secret values", status.values_to_rewrap)
    })
}
