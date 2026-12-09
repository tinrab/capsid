use std::{
    fs::{self, File},
    io::{self, BufRead, BufReader, IsTerminal, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_authority::{read_header, restore_snapshot};
use capsid_client::Client;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{self, Context, SealingKey, Share},
};
use capsid_model::{api::route, snapshot::SnapshotHeader, time::UnixMillis};
use clap::Subcommand;
use serde::Serialize;

use crate::output::Output;

const STAGING: &str = ".snapshot-restore";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Write the controllers' replicated state and the cluster CA to FILE, encrypted under a key the keyring's root key seals"
    )]
    Save { file: PathBuf },

    #[command(about = "Print what a snapshot file holds, without opening it")]
    Inspect { file: PathBuf },

    #[command(
        about = "Build a controller from a snapshot file in a new state directory, before any daemon starts there; the root key comes from --seal-file, or from Shamir shares piped to standard input, one per line"
    )]
    Restore {
        file: PathBuf,

        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        seal_file: Option<PathBuf>,
    },
}

impl Command {
    pub(crate) fn offline(&self) -> bool {
        matches!(self, Self::Inspect { .. } | Self::Restore { .. })
    }
}

#[derive(Serialize)]
struct Saved<'a> {
    path: &'a Path,

    header: SnapshotHeader,
}

pub(crate) async fn save(client: &Client, file: &Path, output: Output) -> Result<ExitCode> {
    let bytes = client
        .post_empty_for_bytes(route::CLUSTER_SNAPSHOTS)
        .await?;
    let header = read_header(&mut bytes.as_slice())?;
    files::atomic_write(file, |out| out.write_all(&bytes))?;
    let saved = Saved { path: file, header };
    output.show(&saved, |out| {
        writeln!(
            out,
            "snapshot of entry {} written to {}",
            saved.header.index,
            file.display()
        )
    })?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn run_offline(command: Command, output: Output) -> Result<ExitCode> {
    match command {
        Command::Save { .. } => Err(Error::internal("saving a snapshot needs the daemon")),
        Command::Inspect { file } => {
            let header = read_header(&mut File::open(&file)?)?;
            output.show(&header, |out| describe(out, &header))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Restore {
            file,
            state_dir,
            seal_file,
        } => {
            restore(&file, &state_dir, seal_file.as_deref(), output)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn describe(out: &mut impl Write, header: &SnapshotHeader) -> io::Result<()> {
    let age = UnixMillis::now()
        .duration_since(header.created_at)
        .as_secs();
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
    writeln!(out, "age\t{age}s")?;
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
    output: Output,
) -> Result<()> {
    files::private_directory(state_dir)?;
    if state_dir.controller_db().exists() || state_dir.cluster().identity().exists() {
        return Err(Error::conflict(
            "the state directory already holds a controller; restore into an empty one",
        ));
    }

    let header = read_header(&mut File::open(file)?)?;
    let root = match seal_file {
        Some(_) if header.root_seal.is_empty() => {
            return Err(Error::denied(
                "the snapshot's keyring has no file seal; pipe its Shamir shares instead",
            ));
        }
        Some(path) => SealingKey::load(path)?
            .open_key(Context::root(header.authority)?, &header.root_seal)
            .map_err(|_| Error::denied("the seal file does not open this snapshot"))?,
        None => read_shares()?,
    };

    // The files appear in the state directory only once all of them are
    // written, so a failed restore can run again.
    let staging = StateRoot::new(state_dir.join(STAGING));
    if staging.exists() {
        fs::remove_dir_all(&staging)?;
    }

    files::private_directory(&staging)?;
    let restored = restore_snapshot(
        &mut BufReader::new(File::open(file)?),
        &staging.controller_db(),
        &root,
        |bytes| {
            files::private_directory(&staging.cluster()).map_err(io::Error::other)?;
            files::atomic_write(&staging.cluster().identity(), |out| out.write_all(bytes))
        },
    )
    .map_err(Error::from)
    .and_then(|header| {
        place(&staging, state_dir)?;
        Ok(header)
    });
    let _ = fs::remove_dir_all(&staging);
    let header = restored?;
    output.show(&header, |out| {
        writeln!(
            out,
            "restored entry {} into {}; start capsid daemon there, then join other controllers",
            header.index,
            state_dir.display()
        )
    })?;
    Ok(())
}

// Moves the restored files from the staging directory into the state
// directory, whose `cluster/` may already hold other files.
fn place(staging: &StateRoot, state_dir: &StateRoot) -> Result<()> {
    for entry in fs::read_dir(staging)? {
        let entry = entry?;
        if entry.file_name() == "cluster" {
            continue;
        }

        let target = state_dir.join(entry.file_name());
        if target.exists() {
            return Err(Error::conflict(format!(
                "{} already exists; restore into an empty state directory",
                target.display()
            )));
        }

        fs::rename(entry.path(), target)?;
    }

    files::private_directory(&state_dir.cluster())?;
    fs::rename(staging.cluster().identity(), state_dir.cluster().identity())?;
    Ok(())
}

fn read_shares() -> Result<SealingKey> {
    if io::stdin().is_terminal() {
        return Err(Error::invalid(
            "pipe the Shamir shares to stdin, one per line; terminal input is refused",
        ));
    }

    let mut shares = Vec::new();
    for line in io::stdin().lock().lines() {
        let line = line?;
        if !line.trim().is_empty() {
            shares.push(line.trim().parse::<Share>()?);
        }
    }
    Ok(SealingKey::from_bytes(&secret::combine(&shares)?)?)
}
