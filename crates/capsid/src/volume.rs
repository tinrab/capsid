use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, NodeId, RequestId, Runtime, Selector, Validate,
    api::route,
    relocation::MoveRequest,
    volume::{
        CreateRequest, Filesystem, GrowRequest, Inspection, Listed, Spec, State, Volume,
        backup::{self, Backup, Policy, PolicyRequest, RestoreRequest},
        parse_size,
    },
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs, WaitArgs},
    output::{Output, Table, or_dash},
    runtime, wait,
};

const VOLUME_TIMEOUT: Duration = Duration::from_secs(200);

#[derive(Args)]
pub(crate) struct CreateArgs {
    name: Name,

    #[arg(
        long,
        help = "The worker to keep the volume on; Capsid picks one without it"
    )]
    node: Option<NodeId>,

    #[arg(
        long,
        value_parser = parse_size,
        required_unless_present = "from_backup",
        help = "The volume's size, such as 10GiB; a volume filled from a backup takes its owner and filesystem, and is at least as large"
    )]
    size: Option<u64>,

    #[arg(long, help = "Fill the volume from this backup")]
    from_backup: Option<Selector>,

    #[arg(
        long,
        requires = "backup_keep",
        help = "A cron pattern to back the volume up by"
    )]
    backup_schedule: Option<String>,

    #[arg(
        long,
        requires = "backup_schedule",
        help = "How many of the schedule's backups to keep"
    )]
    backup_keep: Option<u16>,

    #[arg(
        long,
        default_value_t = 0,
        help = "The user that owns the volume's root directory"
    )]
    uid: u32,

    #[arg(
        long,
        default_value_t = 0,
        help = "The group that owns the volume's root directory"
    )]
    gid: u32,

    #[arg(long, default_value = "ext4", help = "How the volume is formatted")]
    filesystem: Filesystem,

    #[arg(
        long,
        help = "The runtime of the instances that mount it; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[command(flatten)]
    wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    target: Selector,

    #[arg(long, help = "The backup whose data to take")]
    backup: Selector,

    #[arg(
        long,
        value_parser = parse_size,
        help = "The size of the restored volume, which is at least that of the old one and of the backup"
    )]
    size: Option<u64>,

    #[arg(
        long,
        help = "The worker to keep the volume on; Capsid picks one without it"
    )]
    node: Option<NodeId>,

    #[command(flatten)]
    wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a volume, empty or from a backup")]
    Create(Box<CreateArgs>),

    #[command(about = "List the volumes")]
    Ls,

    #[command(about = "Show a volume with its backups and what uses it")]
    Inspect(TargetArgs),

    #[command(about = "Remove a volume with its data, which needs --yes; its backups stay")]
    Rm {
        target: Selector,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Give a volume more room, which it has once what mounts it is stopped and started"
    )]
    Grow {
        target: Selector,

        #[arg(long, value_parser = parse_size, help = "The new size, such as 20GiB")]
        size: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Move a volume that nothing references to another worker")]
    Move {
        target: Selector,

        #[arg(long, help = "The worker to move to; Capsid picks one without it")]
        node: Option<NodeId>,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Replace a volume's data with a backup's; instances that mount it must be stopped"
    )]
    Restore(RestoreArgs),

    #[command(subcommand, about = "Backups of volumes")]
    Backup(BackupCommand),
}

#[derive(Subcommand)]
pub(crate) enum BackupCommand {
    #[command(about = "Back a volume up")]
    Create {
        volume: Selector,

        #[arg(long, help = "A name to call the backup by")]
        name: Option<String>,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the backups, of every volume or of one")]
    Ls { volume: Option<Selector> },

    #[command(about = "Show a backup")]
    Inspect(TargetArgs),

    #[command(about = "Remove a backup")]
    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Set or clear the volume's backup schedule")]
    Schedule {
        volume: Selector,

        #[arg(
            long,
            requires = "keep",
            conflicts_with = "off",
            help = "A cron pattern to back the volume up by"
        )]
        schedule: Option<String>,

        #[arg(
            long,
            requires = "schedule",
            help = "How many of the schedule's backups to keep"
        )]
        keep: Option<u16>,

        #[arg(
            long,
            required_unless_present = "schedule",
            help = "Stop the scheduled backups"
        )]
        off: bool,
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
        Command::Rm {
            target,
            confirm,
            wait,
            request,
        } => {
            confirm.require("the volume and its data")?;
            let path = route::volume_remove(&target);
            let request = IdempotentRequest {
                request_id: request.announce("volume removal", output),
            };
            let volume: Volume = client.post(&path, &request).await?;
            let volume = settle(client, volume, Goal::Removed, wait.or(VOLUME_TIMEOUT)).await?;
            output.line(&volume, &volume.spec.name)?;
        }
        Command::Grow {
            target,
            size,
            request,
        } => {
            let request = GrowRequest {
                request_id: request.announce("volume growth", output),
                size_mib: size,
            };
            let volume: Volume = client.post(&route::volume_grow(&target), &request).await?;
            if volume.growing.is_some() {
                output.progress(format_args!(
                    "{} has the new size once the sandbox that mounts it is stopped and started",
                    volume.spec.name
                ));
            }

            output.line(&volume, &volume.spec.name)?;
        }
        Command::Move {
            target,
            node,
            wait,
            request,
        } => {
            let request = MoveRequest {
                request_id: request.announce("volume move", output),
                node,
                force: false,
            };
            let path = route::volume_move(&target);
            replace(client, &target, &path, &request, wait, output).await?;
        }
        Command::Restore(args) => {
            let request = RestoreRequest {
                request_id: args.request.announce("volume restore", output),
                backup: args.backup.to_string(),
                node: args.node,
                size_mib: args.size,
            };
            let path = route::volume_restore(&args.target);
            replace(client, &args.target, &path, &request, args.wait, output).await?;
        }
        Command::Backup(command) => run_backup(command, client, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn create(client: &Client, args: CreateArgs, output: Output) -> Result<()> {
    let request_id = args.request.announce("volume creation", output);
    let spec = match &args.from_backup {
        Some(target) => {
            let backup: Backup = client.get(&route::backup(target)).await?;
            Spec {
                name: args.name,
                size_mib: args.size.unwrap_or(backup.spec.size_mib),
                ..backup.spec
            }
        }
        None => Spec {
            name: args.name,
            size_mib: args
                .size
                .ok_or_else(|| Error::invalid("a new volume needs --size"))?,
            uid: args.uid,
            gid: args.gid,
            filesystem: args.filesystem,
            runtime: runtime::choose(client, args.runtime, false).await?,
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
    let volume = settle(client, volume, Goal::Ready, args.wait.or(VOLUME_TIMEOUT)).await?;
    output.line(&volume, &volume.spec.name)?;
    Ok(())
}

// Creates the volume unless the project has one of that name.
pub(crate) async fn ensure(client: &Client, spec: Spec, output: Output) -> Result<()> {
    match client.get::<Inspection>(&route::volume(&spec.name)).await {
        Err(error) if error.category() == Category::NotFound => {}
        found => return Ok(found.map(drop)?),
    }

    output.progress(format_args!("creating the volume {}", spec.name));
    let request = CreateRequest {
        request_id: RequestId::new(),
        spec,
        worker: None,
        backup: None,
        backups: None,
    };
    let volume: Volume = client.post(route::VOLUMES, &request).await?;
    settle(client, volume, Goal::Ready, Some(VOLUME_TIMEOUT)).await?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let volumes: Vec<Listed> = client.get(route::VOLUMES).await?;
    let mut table = Table::listing(client, "NAME\tSIZE MIB\tUSED\tSTATE\tOWNER\tID").await?;
    for Listed { volume, usage } in &volumes {
        let owner = volume
            .owner
            .as_ref()
            .map(|owner| format!("{}/{}", owner.workload, owner.ordinal));
        table.project_row(
            volume.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                volume.spec.name,
                volume.spec.size_mib,
                or_dash(usage.map(|usage| format!("{}%", usage.filesystem.percent()))),
                volume.state,
                or_dash(owner),
                volume.id
            ),
        );
    }

    output.table(&volumes, table)?;
    Ok(())
}

// Sends a move or a restore, which replaces the volume with a new allocation:
// the new one takes the data, then the old one is deleted.
async fn replace(
    client: &Client,
    target: &Selector,
    path: &str,
    request: &impl Serialize,
    wait: WaitArgs,
    output: Output,
) -> Result<()> {
    let old: Inspection = client.get(&route::volume(target)).await?;
    let new: Volume = client.post(path, request).await?;
    let wait = wait.or(VOLUME_TIMEOUT);
    let new = settle(client, new, Goal::Ready, wait).await?;
    // Nothing deletes what went with its worker.
    if old.volume.state != State::Lost {
        settle(client, old.volume, Goal::Removed, wait).await?;
    }

    output.line(
        &new,
        format_args!("{}\t{}\t{}", new.spec.name, new.id, new.worker),
    )?;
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
            wait,
            request,
        } => {
            let request = backup::CreateRequest {
                request_id: request.announce("backup creation", output),
                name,
            };
            let mut backup: Backup = client
                .post(&route::volume_backups(&volume), &request)
                .await?;
            if let Some(timeout) = wait.or(VOLUME_TIMEOUT) {
                backup = taken(client, &backup, timeout).await?;
            }

            output.line(&backup, backup.id)?;
        }
        BackupCommand::Ls { volume } => {
            let backups: Vec<Backup> = match volume {
                Some(volume) => client.get(&route::volume_backups(&volume)).await?,
                None => client.get(route::BACKUPS).await?,
            };
            let mut table = Table::new("ID\tNAME\tVOLUME\tSTATE\tTAKEN AT");
            for backup in &backups {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    backup.id,
                    or_dash(backup.name.as_ref()),
                    backup.volume_name,
                    backup.state.kind(),
                    or_dash(backup.taken_at)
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
            output.line(&removed, removed.id)?;
        }
        BackupCommand::Schedule {
            volume,
            schedule,
            keep,
            off: _,
        } => {
            let request = PolicyRequest {
                policy: policy(schedule, keep)?,
            };
            let updated: Volume = client
                .post(&route::volume_backup_policy(&volume), &request)
                .await?;
            output.line(&updated, &updated.spec.name)?;
        }
    }
    Ok(())
}

async fn taken(client: &Client, backup: &Backup, timeout: Duration) -> Result<Backup> {
    let path = route::backup(backup.id);
    wait::until_changed(
        client,
        timeout,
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

// Waits until the volume reached its goal; without `wait`, answers with it as
// it is.
async fn settle(
    client: &Client,
    volume: Volume,
    goal: Goal,
    wait: Option<Duration>,
) -> Result<Volume> {
    let Some(timeout) = wait else {
        return Ok(volume);
    };
    if let Some(result) = settled(&volume, goal) {
        return result.map(|()| volume);
    }

    let path = route::volume(volume.id);
    wait::until_changed(
        client,
        timeout,
        async || {
            let inspection: Inspection = client.get(&path).await?;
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
