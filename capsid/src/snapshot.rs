use std::{
    fs::File,
    io::{self, BufRead, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_authority::read_header;
use capsid_client::Client;
use capsid_cluster::{Succeeded, SuccessionOptions};
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{self, Context, SealingKey, Share},
};
use capsid_model::{
    NodeId, api::route, cluster::Endpoint, snapshot::SnapshotHeader, time::UnixMillis,
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{
    cli::Scope,
    output::{Output, elapsed, or_dash},
    piped, session,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Write the controllers' replicated state and the cluster CA to FILE, encrypted under a key the keyring's root key seals"
    )]
    Save { file: PathBuf },

    #[command(flatten)]
    Host(HostCommand),
}

#[derive(Subcommand)]
pub(crate) enum HostCommand {
    #[command(about = "Print what a snapshot file holds, without opening it")]
    Inspect { file: PathBuf },

    #[command(
        about = "Make this host the only controller of the cluster in a snapshot file, while no daemon runs here; the root key comes from --seal-file, or from Shamir shares piped to standard input, one per line"
    )]
    Restore {
        file: PathBuf,

        #[arg(
            long,
            help = "The state directory, which may be empty, or that of another controller"
        )]
        state_dir: StateRoot,

        #[arg(long, help = "The seal file that opens the snapshot")]
        seal_file: Option<PathBuf>,

        #[arg(
            long,
            help = "Move the files of the controller that is there aside; its worker keeps everything"
        )]
        replace: bool,

        #[command(flatten)]
        succession: SuccessionArgs,
    },
}

// Of a controller that goes on alone, for a restore and for a rebuild.
#[derive(Args)]
pub(crate) struct SuccessionArgs {
    #[arg(
        long,
        help = "Where other hosts reach this controller; by default the address of the one it follows"
    )]
    endpoint: Option<Endpoint>,

    #[arg(
        long = "revoke",
        value_name = "NODE",
        help = "A host that joined or was revoked after the state was saved and must not come back; repeatable"
    )]
    revoke: Vec<NodeId>,
}

impl SuccessionArgs {
    pub(crate) fn options(self, replace: bool) -> SuccessionOptions {
        SuccessionOptions {
            endpoint: self.endpoint,
            revoke: self.revoke,
            replace,
        }
    }
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Save { .. } => Scope::Daemon,
            Self::Host(_) => Scope::Host,
        }
    }
}

#[derive(Serialize)]
struct Saved<'a> {
    path: &'a Path,

    header: SnapshotHeader,
}

#[derive(Serialize)]
struct Restored {
    #[serde(flatten)]
    header: SnapshotHeader,

    #[serde(flatten)]
    succeeded: Succeeded,
}

impl Restored {
    fn describe(&self, out: &mut impl Write) -> io::Result<()> {
        let Self { header, succeeded } = self;
        let age = elapsed(header.created_at, succeeded.at);
        writeln!(
            out,
            "restored entry {} of cluster {}, saved {age} ago",
            header.index, header.cluster
        )?;
        describe_succession(out, succeeded)?;
        writeln!(
            out,
            "\nChanges of those {age} are lost. API tokens, sessions, and hosts that were revoked since then are valid again: revoke them once more."
        )
    }
}

// Who the controller is now, and what it takes to have the cluster back.
pub(crate) fn describe_succession(out: &mut impl Write, succeeded: &Succeeded) -> io::Result<()> {
    writeln!(
        out,
        "this host is controller {} as node {}, at {}",
        succeeded.member,
        succeeded.node,
        or_dash(succeeded.endpoint)
    )?;
    if let Some(replaced) = &succeeded.replaced {
        writeln!(out, "the files it had are in {}", replaced.display())?;
    }

    writeln!(out, "\nStart its daemon now.")?;
    if !succeeded.expected.is_empty() {
        writeln!(out, "These workers reconnect automatically:")?;
        for node in &succeeded.expected {
            writeln!(out, "  {node}")?;
        }
    }

    if !succeeded.lost.is_empty() {
        writeln!(
            out,
            "These hosts had controllers, and come back with `capsid node join-controller --replace`:"
        )?;
        for node in &succeeded.lost {
            writeln!(out, "  {node}")?;
        }
    }

    writeln!(
        out,
        "`capsid cluster nodes` shows which ones have; `capsid cluster forget` gives up one whose host is gone."
    )
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    output: Output,
) -> Result<ExitCode> {
    match command {
        Command::Save { file } => {
            session::run(target, async |client| {
                save(client, &file, output).await?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::Host(HostCommand::Inspect { file }) => {
            let header = read_header(&mut File::open(&file)?)?;
            output.show(&header, |out| describe(out, &header))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Host(HostCommand::Restore {
            file,
            state_dir,
            seal_file,
            replace,
            succession,
        }) => {
            let options = succession.options(replace);
            restore(&file, &state_dir, seal_file.as_deref(), options, output)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

async fn save(client: &Client, file: &Path, output: Output) -> Result<()> {
    let bytes = client
        .post_empty_for_bytes(route::CLUSTER_SNAPSHOTS)
        .await?;
    let header = read_header(&mut bytes.as_slice())?;
    files::atomic_write(file, |out| out.write_all(&bytes))?;
    let saved = Saved { path: file, header };
    output.line(
        &saved,
        format_args!(
            "snapshot of entry {} written to {}",
            saved.header.index,
            file.display()
        ),
    )?;
    Ok(())
}

fn describe(out: &mut impl Write, header: &SnapshotHeader) -> io::Result<()> {
    let age = elapsed(header.created_at, UnixMillis::now());
    writeln!(out, "id\t{}", header.id)?;
    writeln!(out, "cluster\t{}", header.cluster)?;
    writeln!(out, "authority\t{}", header.authority)?;
    writeln!(
        out,
        "controller\t{} (member {})",
        header.controller, header.member
    )?;
    writeln!(out, "entry\t{}", header.index)?;
    writeln!(out, "schema\t{}", header.schema)?;
    writeln!(out, "age\t{age}")?;
    let seal = if header.root_seal.is_empty() {
        "shares only"
    } else {
        "seal file or shares"
    };
    writeln!(out, "opens with\t{seal}")
}

fn restore(
    file: &Path,
    state_dir: &StateRoot,
    seal_file: Option<&Path>,
    options: SuccessionOptions,
    output: Output,
) -> Result<()> {
    let header = read_header(&mut File::open(file)?)?;
    let root = match seal_file {
        Some(_) if header.root_seal.is_empty() => {
            return Err(Error::denied(
                "the snapshot's keyring has no file seal; pipe its Shamir shares instead",
            ));
        }
        Some(path) => SealingKey::load(path)?
            .open_key(Context::root(header.authority)?, &header.root_seal)
            .map_err(|error| {
                Error::denied("the seal file does not open this snapshot").with_source(error)
            })?,
        None => read_shares()?,
    };
    let (header, succeeded) =
        capsid_cluster::restore(state_dir, File::open(file)?, &root, options)?;
    let restored = Restored { header, succeeded };
    output.show(&restored, |out| restored.describe(out))?;
    Ok(())
}

fn read_shares() -> Result<SealingKey> {
    let mut shares = Vec::new();
    for line in piped::stdin("the Shamir shares, one per line,")?.lines() {
        let line = line?;
        if !line.trim().is_empty() {
            shares.push(line.trim().parse::<Share>()?);
        }
    }
    Ok(SealingKey::from_bytes(&secret::combine(&shares)?)?)
}
