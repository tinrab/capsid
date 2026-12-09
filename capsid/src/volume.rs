use std::{io::Write, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, NodeId, Runtime, Selector, Validate,
    api::route,
    relocation::MoveRequest,
    volume::{
        CreateRequest, Filesystem, Inspection, Ownership, Spec, State, Volume,
        backup::{self, Backup, Policy, PolicyRequest, RestoreRequest},
        parse_size,
    },
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{Output, Table},
    wait,
};

const TIMEOUT: Duration = Duration::from_secs(200);

#[derive(Args)]
pub(crate) struct CreateArgs {
    name: String,

    #[arg(long)]
    node: Option<NodeId>,

    #[arg(
        long,
        value_parser = parse_size,
        required_unless_present = "from_backup",
        help = "The volume's size, such as 10GiB; a volume filled from a backup takes its size, owner, and filesystem"
    )]
    size: Option<u64>,

    #[arg(long, conflicts_with = "size")]
    from_backup: Option<Selector>,

    #[arg(long, requires = "backup_keep")]
    backup_schedule: Option<String>,

    #[arg(long, requires = "backup_schedule")]
    backup_keep: Option<u16>,

    #[arg(long, default_value_t = 0)]
    uid: u32,

    #[arg(long, default_value_t = 0)]
    gid: u32,

    #[arg(long, default_value = "ext4")]
    filesystem: Filesystem,

    #[arg(long, default_value = "firecracker")]
    runtime: Runtime,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Create(Box<CreateArgs>),

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Move a volume that nothing references to another worker")]
    Move {
        target: Selector,

        #[arg(long)]
        node: Option<NodeId>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Replace a volume's data with a backup's; instances that mount it must be stopped"
    )]
    Restore {
        target: Selector,

        #[arg(long)]
        backup: String,

        #[arg(long)]
        node: Option<NodeId>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(subcommand)]
    Backup(BackupCommand),
}

#[derive(Subcommand)]
pub(crate) enum BackupCommand {
    Create {
        volume: Selector,

        #[arg(long)]
        name: Option<String>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls {
        volume: Option<Selector>,
    },

    Inspect(TargetArgs),

    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Set or clear the volume's backup schedule")]
    Schedule {
        volume: Selector,

        #[arg(long, requires = "keep", conflicts_with = "off")]
        schedule: Option<String>,

        #[arg(long, requires = "schedule")]
        keep: Option<u16>,

        #[arg(long, required_unless_present = "schedule")]
        off: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Goal {
    Ready,

    Removed,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create(args) => create(client, *args, output).await?,
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let volume: Inspection = client.get(&route::volume(&args.target)).await?;
            output.describe(&volume)?;
        }
        Command::Rm { target, request } => {
            let path = route::volume_remove(&target);
            let request = IdempotentRequest {
                request_id: request.announce("volume removal", output),
            };
            let volume: Volume = client.post(&path, &request).await?;
            let removed = wait_for(client, &volume, Goal::Removed).await?;
            output.show(&removed, |out| writeln!(out, "{}", removed.spec.name))?;
        }
        Command::Move {
            target,
            node,
            request,
        } => move_volume(client, &target, node, request, output).await?,
        Command::Restore {
            target,
            backup,
            node,
            request,
        } => restore(client, &target, backup, node, request, output).await?,
        Command::Backup(command) => run_backup(command, client, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn create(client: &Client, args: CreateArgs, output: Output) -> Result<()> {
    let request_id = args.request.announce("volume", output);
    let spec = match &args.from_backup {
        Some(target) => {
            let backup: Backup = client.get(&route::backup(target)).await?;
            Spec {
                name: args.name.parse()?,
                ..backup.spec
            }
        }
        None => Spec {
            name: args.name.parse()?,
            size_mib: args
                .size
                .ok_or_else(|| Error::invalid("a new volume needs --size"))?,
            uid: args.uid,
            gid: args.gid,
            filesystem: args.filesystem,
            runtime: args.runtime,
        },
    };
    spec.validate()?;
    let backups = policy(args.backup_schedule, args.backup_keep)?;
    let request = CreateRequest {
        request_id,
        spec,
        worker: args.node,
        backup: args.from_backup.as_ref().map(Selector::to_string),
        backups,
    };
    let volume: Volume = client.post(route::VOLUMES, &request).await?;
    let volume = wait_for(client, &volume, Goal::Ready).await?;
    output.show(&volume, |out| writeln!(out, "{}", volume.spec.name))?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let volumes: Vec<Volume> = client.get(route::VOLUMES).await?;
    let mut table = Table::listing(client, "NAME\tSIZE_MIB\tSTATE\tOWNER\tVOLUME").await?;
    for volume in &volumes {
        let owner = volume.owner.as_ref().map_or_else(
            || "-".to_owned(),
            |owner| format!("{}/{}", owner.workload, owner.ordinal),
        );
        table.project_row(
            volume.project,
            format_args!(
                "{}\t{}\t{}\t{owner}\t{}",
                volume.spec.name, volume.spec.size_mib, volume.state, volume.id
            ),
        );
    }

    output.table(&volumes, table)?;
    Ok(())
}

async fn move_volume(
    client: &Client,
    target: &Selector,
    node: Option<NodeId>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let old: Inspection = client.get(&route::volume(target)).await?;
    let request = MoveRequest {
        request_id: request.announce("volume move", output),
        node,
        force: false,
    };
    let new: Volume = client.post(&route::volume_move(target), &request).await?;
    // The new allocation imports the data, then the old one is deleted.
    let moved = wait_for(client, &new, Goal::Ready).await?;
    wait_for(client, &old.volume, Goal::Removed).await?;
    output.show(&moved, |out| {
        writeln!(
            out,
            "{}\t{}",
            moved.spec.name,
            moved
                .worker
                .map_or_else(|| "-".to_owned(), |node| node.to_string())
        )
    })?;
    Ok(())
}

async fn restore(
    client: &Client,
    target: &Selector,
    backup: String,
    node: Option<NodeId>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let old: Inspection = client.get(&route::volume(target)).await?;
    let request = RestoreRequest {
        request_id: request.announce("volume restore", output),
        backup,
        node,
    };
    let new: Volume = client
        .post(&route::volume_restore(target), &request)
        .await?;
    let restored = wait_for(client, &new, Goal::Ready).await?;
    if old.volume.state != State::Lost {
        wait_for(client, &old.volume, Goal::Removed).await?;
    }

    output.show(&restored, |out| {
        writeln!(out, "{}\t{}", restored.spec.name, restored.id)
    })?;
    Ok(())
}

fn policy(schedule: Option<String>, keep: Option<u16>) -> Result<Option<Policy>> {
    let (Some(schedule), Some(keep)) = (schedule, keep) else {
        return Ok(None);
    };
    let policy = Policy { schedule, keep };
    policy.validate()?;
    Ok(Some(policy))
}

async fn run_backup(command: BackupCommand, client: &Client, output: Output) -> Result<()> {
    match command {
        BackupCommand::Create {
            volume,
            name,
            request,
        } => {
            let request = backup::CreateRequest {
                request_id: request.announce("volume backup", output),
                name,
            };
            let created: Backup = client
                .post(&route::volume_backups(&volume), &request)
                .await?;
            let taken = wait_for_backup(client, &created).await?;
            output.show(&taken, |out| writeln!(out, "{}", taken.id))?;
        }
        BackupCommand::Ls { volume } => {
            let backups: Vec<Backup> = match volume {
                Some(volume) => client.get(&route::volume_backups(&volume)).await?,
                None => client.get(route::BACKUPS).await?,
            };
            let mut table = Table::new("BACKUP\tNAME\tVOLUME\tSTATE\tTAKEN_AT");
            for backup in &backups {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    backup.id,
                    backup.name.as_deref().unwrap_or("-"),
                    backup.volume_name,
                    backup.state.kind(),
                    backup
                        .taken_at
                        .map_or_else(|| "-".to_owned(), |at| at.to_string())
                ));
            }

            output.table(&backups, table)?;
        }
        BackupCommand::Inspect(args) => {
            let backup: Backup = client.get(&route::backup(&args.target)).await?;
            output.describe(&backup)?;
        }
        BackupCommand::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("backup removal", output),
            };
            let removed: Backup = client
                .post(&route::backup_remove(&target), &request)
                .await?;
            output.show(&removed, |out| writeln!(out, "{}", removed.id))?;
        }
        BackupCommand::Schedule {
            volume,
            schedule,
            keep,
            off: _,
            request,
        } => {
            let request = PolicyRequest {
                request_id: request.announce("backup schedule", output),
                policy: policy(schedule, keep)?,
            };
            let updated: Volume = client
                .post(&route::volume_backup_policy(&volume), &request)
                .await?;
            output.show(&updated, |out| writeln!(out, "{}", updated.spec.name))?;
        }
    }
    Ok(())
}

async fn wait_for_backup(client: &Client, backup: &Backup) -> Result<Backup> {
    let path = route::backup(backup.id);
    wait::until(
        TIMEOUT,
        async || {
            let backup: Backup = client.get(&path).await?;
            match &backup.state {
                backup::State::Ready => Ok(Some(backup)),
                backup::State::Failed { reason } => Err(Error::internal(reason.clone())),
                backup::State::Creating => Ok(None),
            }
        },
        || "the backup remains pending; inspect it and retry the original request ID".into(),
    )
    .await
}

async fn wait_for(client: &Client, volume: &Volume, goal: Goal) -> Result<Volume> {
    if let Some(result) = settled(volume, goal) {
        return result.map(|()| volume.clone());
    }

    let path = route::volume(volume.id);
    wait::until(
        TIMEOUT,
        async || {
            let inspection: Inspection = client.get(&path).await?;
            if matches!(inspection.ownership, Ownership::Uncertain { .. }) {
                return Err(Error::conflict(
                    "volume ownership is uncertain after an unobserved spawn; the disk remains fenced until a host reboot proves that the child terminated; inspect the volume before retrying",
                ));
            }

            match settled(&inspection.volume, goal) {
                Some(Ok(())) => Ok(Some(inspection.volume)),
                Some(Err(error)) => Err(error),
                None => Ok(None),
            }
        },
        || {
            "volume operation remains pending; inspect the volume and retry the original request ID"
                .into()
        },
    )
    .await
}

fn settled(volume: &Volume, goal: Goal) -> Option<Result<()>> {
    match (&volume.state, goal) {
        (State::Ready, Goal::Ready) | (State::Removed, Goal::Removed) => Some(Ok(())),
        (State::Failed { reason }, _) => Some(Err(Error::internal(reason.clone()))),
        (State::Lost, _) => Some(Err(Error::conflict(
            "the volume's worker was declared lost; restore the volume from a backup",
        ))),
        (State::Removed, Goal::Ready) => Some(Err(Error::conflict(
            "volume was removed; the original request cannot create a replacement",
        ))),
        _ => None,
    }
}
