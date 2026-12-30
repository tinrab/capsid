use std::{
    fs::File,
    io::{self, BufRead, Seek as _, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    str::FromStr,
};

use capsid_authority::read_header;
use capsid_client::Client;
use capsid_cluster::{Succeeded, SuccessionOptions, SuccessionSource};
use capsid_core::{ErrorReport as _, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{self, Context, SealingKey, Share},
};
use capsid_model::{
    NodeId,
    api::route,
    cluster::Endpoint,
    offsite::{Address, Backup, BackupName},
    snapshot::{Accept, Accepted, SnapshotHeader},
    time::UnixMillis,
};
use capsid_offsite::{Bucket, Repository, backups, fetch_snapshot};
use clap::{Args, Subcommand};
use serde::Serialize;
use tokio::fs::File as DiskFile;

use crate::{
    cli::Scope,
    cluster_backup::{BucketArgs, credentials},
    download,
    install::record::HostRecord,
    output::{Output, Table, elapsed},
    piped, session,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Write the controllers' replicated state and the cluster CA to FILE, encrypted under a key the keyring's root key seals"
    )]
    Save { file: PathBuf },

    #[command(
        about = "Let hosts delete what a restored or rebuilt state doesn't have, once you have checked that it's the right one"
    )]
    Accept {
        #[arg(
            long,
            help = "Give up every worker that hasn't come back, and fill their volumes from the newest backups; at least one worker must be online"
        )]
        new_hosts: bool,
    },

    #[command(flatten)]
    Host(Box<HostCommand>),
}

#[derive(Subcommand)]
pub(crate) enum HostCommand {
    #[command(
        about = "List the backups in a bucket, without opening them; the credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
    )]
    Ls {
        #[arg(help = "The bucket and the prefix in it, as s3://BUCKET/PREFIX")]
        address: Address,

        #[command(flatten)]
        bucket: BucketArgs,
    },

    #[command(about = "Print what a snapshot holds, without opening it")]
    Inspect {
        #[command(flatten)]
        source: SourceArgs,
    },

    #[command(
        about = "Make this host the only controller of the cluster in a snapshot, while no daemon runs here; the root key comes from --seal-file, or from Shamir shares piped to standard input, one per line"
    )]
    Restore {
        #[command(flatten)]
        source: SourceArgs,

        #[arg(
            long,
            help = "The state directory, which may be empty, or that of another controller"
        )]
        state_dir: StateRoot,

        #[arg(long, help = "The seal file that opens the snapshot")]
        seal_file: Option<PathBuf>,

        #[arg(
            long,
            help = "Move aside the files of the controller that is there; the sandboxes and volumes of its worker stay"
        )]
        replace: bool,

        #[arg(
            long,
            help = "No other host of the cluster is left, so this one needn't have the `peer/` directory that a cluster with relays is known by"
        )]
        new_hosts: bool,

        #[command(flatten)]
        succession: SuccessionArgs,
    },
}

// Where a snapshot is: a file that `snapshot save` wrote, or a bucket.
#[derive(Debug, Clone)]
enum Source {
    File(PathBuf),
    Bucket(Address),
}

impl FromStr for Source {
    type Err = Error;

    fn from_str(source: &str) -> Result<Self> {
        if source.contains("://") {
            return Ok(Self::Bucket(source.parse()?));
        }
        Ok(Self::File(PathBuf::from(source)))
    }
}

#[derive(Args)]
pub(crate) struct SourceArgs {
    #[arg(
        value_name = "FILE",
        help = "The snapshot file, or a bucket with backups as s3://BUCKET/PREFIX, whose credentials come from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
    )]
    source: Source,

    #[arg(
        long,
        value_name = "NAME",
        help = "Which backup in the bucket to take, as `snapshot ls` names it; by default the newest"
    )]
    backup: Option<BackupName>,

    #[command(flatten)]
    bucket: BucketArgs,
}

// A snapshot on this machine, with the backup in a bucket that it is of.
struct Fetched {
    file: File,

    source: Option<SuccessionSource>,
}

impl SourceArgs {
    async fn fetch(self) -> Result<Fetched> {
        let address = match self.source {
            Source::File(_) if self.backup.is_some() => {
                return Err(Error::invalid("--backup names one in a bucket"));
            }
            Source::File(path) => {
                return Ok(Fetched {
                    file: File::open(&path)?,
                    source: None,
                });
            }
            Source::Bucket(address) => address,
        };
        let location = self.bucket.location(address)?;
        let credentials = credentials()?;
        let bucket = Bucket::create(&location, &credentials)?;
        let backup = match self.backup {
            Some(backup) => backup,
            None => backups(&bucket)
                .await?
                .pop()
                .ok_or_else(|| Error::not_found(format!("{} has no backup", location.address)))?,
        };
        let mut file = DiskFile::from_std(tempfile::tempfile()?);
        fetch_snapshot(&bucket, backup, &mut file).await?;
        let mut file = file.into_std().await;
        file.rewind()?;
        Ok(Fetched {
            file,
            source: Some(SuccessionSource {
                location,
                credentials,
                backup,
            }),
        })
    }
}

// Of a controller that goes on alone, for a restore and for a rebuild.
#[derive(Args)]
pub(crate) struct SuccessionArgs {
    #[arg(
        long,
        help = "Where other hosts reach this controller; by default the address it had, or that of the controller it replaces"
    )]
    endpoint: Option<Endpoint>,

    #[arg(
        long,
        value_name = "NODE",
        help = "A host that joined or was revoked after the state was saved and must not come back; repeat for several"
    )]
    revoke: Vec<NodeId>,
}

impl From<SuccessionArgs> for SuccessionOptions {
    fn from(args: SuccessionArgs) -> Self {
        Self {
            endpoint: args.endpoint,
            revoke: args.revoke,
            source: None,
            new_hosts: false,
        }
    }
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Save { .. } | Self::Accept { .. } => Scope::Daemon,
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
    header: SnapshotHeader,

    succession: Succeeded,

    // No other host is left, so none reconnects.
    #[serde(skip)]
    new_hosts: bool,

    #[serde(skip_serializing_if = "Option::is_none")]
    backup: Option<FromBucket>,
}

// What the index of a backup in a bucket says of it.
#[derive(Serialize)]
struct FromBucket {
    backup: Backup,

    // The command that sets a host up as the leader was that made the backup.
    #[serde(skip_serializing_if = "Option::is_none")]
    install: Option<String>,
}

impl Restored {
    fn describe(&self, out: &mut impl Write) -> io::Result<()> {
        let Self {
            header,
            succession,
            new_hosts,
            backup,
        } = self;
        let age = elapsed(header.created_at, succession.at);
        writeln!(
            out,
            "restored entry {} of cluster {}, saved {age} ago",
            header.index, header.cluster
        )?;
        if *new_hosts {
            describe_controller(out, succession)?;
            writeln!(
                out,
                "\nStart its daemon now, and join the other hosts that the cluster needs. Then run `capsid cluster snapshot accept --new-hosts`."
            )?;
        } else {
            describe_succession(out, succession)?;
        }

        if let Some(FromBucket { backup, install }) = backup {
            writeln!(
                out,
                "\nThe daemon fetches what backup {} has from the bucket: {} files.",
                backup.name, backup.files
            )?;
            if backup.missing > 0 {
                writeln!(
                    out,
                    "It lacks {} more, such as of {}.",
                    backup.missing,
                    backup.lacks.join(", ")
                )?;
            }

            if let Some(install) = install {
                writeln!(out, "The host that made it was set up with:\n  {install}")?;
            }
        }

        writeln!(
            out,
            "\nChanges of those {age} are lost. API tokens, sessions, and hosts that were revoked since then are valid again: revoke them once more."
        )
    }
}

fn describe_controller(out: &mut impl Write, succession: &Succeeded) -> io::Result<()> {
    write!(
        out,
        "this host is controller {} as node {}",
        succession.member, succession.node
    )?;
    match succession.endpoint {
        Some(endpoint) => writeln!(out, ", at {endpoint}")?,
        None => writeln!(out)?,
    }

    if let Some(replaced) = &succession.replaced {
        writeln!(out, "the files it had are in {}", replaced.display())?;
    }
    Ok(())
}

// Who the controller is now, and what it takes to have the cluster back.
pub(crate) fn describe_succession(out: &mut impl Write, succession: &Succeeded) -> io::Result<()> {
    describe_controller(out, succession)?;
    writeln!(
        out,
        "\nStart its daemon now. Hosts keep what this state doesn't have until you run `capsid cluster snapshot accept`."
    )?;
    if !succession.expected.is_empty() {
        writeln!(out, "These workers reconnect automatically:")?;
        for node in &succession.expected {
            writeln!(out, "  {node}")?;
        }
    }

    if !succession.lost.is_empty() {
        writeln!(
            out,
            "These hosts had controllers, and come back with `capsid node join-controller --replace`:"
        )?;
        for node in &succession.lost {
            writeln!(out, "  {node}")?;
        }
    }

    if succession.expected.is_empty() && succession.lost.is_empty() {
        return Ok(());
    }

    writeln!(
        out,
        "`capsid cluster nodes` shows which hosts are back; give up one that is gone with `capsid cluster forget`."
    )
}

fn describe_accepted(out: &mut dyn Write, accepted: &Accepted) -> io::Result<()> {
    writeln!(
        out,
        "accepted: hosts now delete what this state doesn't have"
    )?;
    for node in &accepted.forgotten {
        writeln!(out, "gave up worker {node}")?;
    }

    for refill in &accepted.volumes {
        let volume = &refill.volume;
        match (&refill.failure, refill.backed_up_at) {
            (Some(failure), _) => writeln!(out, "volume {volume} stays lost: {failure}")?,
            (None, Some(taken_at)) => writeln!(
                out,
                "volume {volume} gets its backup from {}",
                taken_at.timestamp()
            )?,
            (None, None) => writeln!(out, "volume {volume} gets its backup")?,
        }
    }
    Ok(())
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
        Command::Accept { new_hosts } => {
            session::run(target, async |client| {
                let accepted: Accepted = client
                    .post(route::CLUSTER_SNAPSHOT_ACCEPT, &Accept { new_hosts })
                    .await?;
                output.show(&accepted, |out| describe_accepted(out, &accepted))?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::Host(command) => run_here(*command, output).await,
    }
}

async fn run_here(command: HostCommand, output: Output) -> Result<ExitCode> {
    match command {
        HostCommand::Ls { address, bucket } => {
            let bucket = Bucket::create(&bucket.location(address)?, &credentials()?)?;
            let names = backups(&bucket).await?;
            let mut table = Table::new("NAME\tTIME");
            for name in &names {
                table.row(format_args!("{name}\t{}", name.at.timestamp()));
            }

            output.table(&names, table)?;
        }
        HostCommand::Inspect { source } => {
            let header = read_header(&mut source.fetch().await?.file)?;
            output.show(&header, |out| describe(out, &header))?;
        }
        HostCommand::Restore {
            source,
            state_dir,
            seal_file,
            replace,
            new_hosts,
            succession,
        } => {
            let mut fetched = source.fetch().await?;
            let key = open_key(&mut fetched.file, seal_file.as_deref())?;
            let options = SuccessionOptions {
                source: fetched.source.clone(),
                new_hosts,
                ..succession.into()
            };
            let restored =
                capsid_cluster::restore(&state_dir, fetched.file, &key, replace, options)?;
            let backup = match fetched.source.zip(restored.offsite_key) {
                Some((source, key)) => read_index(source, key)
                    .await
                    .inspect_err(|error| {
                        // The host is restored already, and its daemon reads the index itself.
                        diagnostic::warning!("reading what the backup has: {}", error.report());
                    })
                    .ok(),
                None => None,
            };
            let restored = Restored {
                header: restored.header,
                succession: restored.succession,
                new_hosts,
                backup,
            };
            output.show(&restored, |out| restored.describe(out))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn read_index(source: SuccessionSource, key: SealingKey) -> Result<FromBucket> {
    let bucket = Bucket::create(&source.location, &source.credentials)?;
    let index = Repository::new(bucket, key).index(source.backup).await?;
    let install = index
        .host
        .map(|host| HostRecord::parse(&serde_json::to_vec(&host)?))
        .transpose()?
        .map(|host| host.setup.install_line());
    Ok(FromBucket {
        backup: index.backup,
        install,
    })
}

async fn save(client: &Client, file: &Path, output: Output) -> Result<()> {
    download::into_file(file, async |out| Ok(client.save_snapshot(out).await?)).await?;
    let header = read_header(&mut File::open(file)?)?;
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
    writeln!(out, "release\t{}", header.release)?;
    writeln!(out, "schema\t{}", header.schema)?;
    writeln!(out, "age\t{age}")?;
    let seal = if header.root_seal.is_empty() {
        "shares only"
    } else {
        "seal file or shares"
    };
    writeln!(out, "opens with\t{seal}")
}

// The root key that opens the snapshot in `file`.
fn open_key(file: &mut File, seal_file: Option<&Path>) -> Result<SealingKey> {
    let header = read_header(file)?;
    file.rewind()?;
    match seal_file {
        Some(_) if header.root_seal.is_empty() => Err(Error::denied(
            "the snapshot's keyring has no file seal; pipe its Shamir shares instead",
        )),
        Some(path) => SealingKey::load(path)?
            .open_key(Context::root(header.authority)?, &header.root_seal)
            .map_err(|error| {
                Error::denied("the seal file does not open this snapshot").with_source(error)
            }),
        None => read_shares(),
    }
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
