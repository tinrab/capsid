use std::{io::Write, process::ExitCode, time::Duration};

use capsid::error::{Error, Result};
use capsid_client::Client;
use capsid_model::{
    IdempotentRequest, NodeId, Runtime, Validate,
    api::route,
    relocation::MoveRequest,
    volume::{
        CreateRequest, Filesystem, Inspection, Ownership, Spec, State, Volume,
        backup::{self, Backup, Policy, PolicyRequest, RestoreRequest},
        parse_size,
    },
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
    project::{self, ProjectNames},
    wait,
};

const TIMEOUT: Duration = Duration::from_secs(200);

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(long)]
        node: Option<NodeId>,

        // A volume filled from a backup takes its size, owner, and
        // filesystem.
        #[arg(long, value_parser = parse_size, required_unless_present = "from_backup")]
        size: Option<u64>,

        #[arg(long, conflicts_with = "size")]
        from_backup: Option<String>,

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
    },

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Moves a volume that nothing references to another worker.
    Move {
        target: String,

        #[arg(long)]
        node: Option<NodeId>,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Replaces a volume's data with a backup's; instances that mount it must
    // be stopped.
    Restore {
        target: String,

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
        volume: String,

        #[arg(long)]
        name: Option<String>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls {
        volume: Option<String>,
    },

    Inspect(TargetArgs),

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Sets or clears the volume's backup schedule.
    Schedule {
        volume: String,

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

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            node,
            size,
            from_backup,
            backup_schedule,
            backup_keep,
            uid,
            gid,
            filesystem,
            runtime,
            request,
        } => {
            let request_id = request.announce("volume", json);
            let spec = match &from_backup {
                Some(target) => {
                    let backup: Backup =
                        client.get(&route::backup(route::selector(target)?)).await?;
                    Spec {
                        name: name.parse()?,
                        ..backup.spec
                    }
                }
                None => Spec {
                    name: name.parse()?,
                    size_mib: size.ok_or_else(|| Error::invalid("a new volume needs --size"))?,
                    uid,
                    gid,
                    filesystem,
                    runtime,
                },
            };
            spec.validate()?;
            let backups = policy(backup_schedule, backup_keep)?;
            let request = CreateRequest {
                request_id,
                spec,
                worker: node,
                backup: from_backup,
                backups,
            };
            let volume: Volume = client.post(route::VOLUMES, &request).await?;
            let volume = wait_for(client, &volume, Goal::Ready).await?;
            output::show(json, &volume, |out| writeln!(out, "{}", volume.spec.name))?;
        }
        Command::Ls => {
            let volumes: Vec<Volume> = client.get(route::VOLUMES).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &volumes, |out| {
                writeln!(
                    out,
                    "{}NAME\tSIZE_MIB\tSTATE\tVOLUME",
                    ProjectNames::header(projects)
                )?;
                for volume in &volumes {
                    writeln!(
                        out,
                        "{}{}\t{}\t{:?}\t{}",
                        ProjectNames::capsid(projects, volume.project),
                        volume.spec.name,
                        volume.spec.size_mib,
                        volume.state,
                        volume.id
                    )?;
                }
                Ok(())
            })?;
        }
        Command::Inspect(args) => {
            let volume: Inspection = client
                .get(&route::volume(route::selector(&args.target)?))
                .await?;
            output::describe(json, &volume)?;
        }
        Command::Rm { target, request } => {
            let path = route::volume_remove(route::selector(&target)?);
            let request = IdempotentRequest {
                request_id: request.announce("volume removal", json),
            };
            let volume: Volume = client.post(&path, &request).await?;
            let removed = wait_for(client, &volume, Goal::Removed).await?;
            output::show(json, &removed, |out| writeln!(out, "{}", removed.spec.name))?;
        }
        Command::Move {
            target,
            node,
            request,
        } => {
            let selector = route::selector(&target)?;
            let old: Inspection = client.get(&route::volume(selector)).await?;
            let request = MoveRequest {
                request_id: request.announce("volume move", json),
                node,
            };
            let new: Volume = client.post(&route::volume_move(selector), &request).await?;
            // The new allocation imports the data, then the old one is deleted.
            let moved = wait_for(client, &new, Goal::Ready).await?;
            wait_for(client, &old.volume, Goal::Removed).await?;
            output::show(json, &moved, |out| {
                writeln!(
                    out,
                    "{}\t{}",
                    moved.spec.name,
                    moved
                        .worker
                        .map_or_else(|| "-".to_owned(), |node| node.to_string())
                )
            })?;
        }
        Command::Restore {
            target,
            backup,
            node,
            request,
        } => {
            let selector = route::selector(&target)?;
            let old: Inspection = client.get(&route::volume(selector)).await?;
            let request = RestoreRequest {
                request_id: request.announce("volume restore", json),
                backup,
                node,
            };
            let new: Volume = client
                .post(&route::volume_restore(selector), &request)
                .await?;
            let restored = wait_for(client, &new, Goal::Ready).await?;
            if old.volume.state != State::Lost {
                wait_for(client, &old.volume, Goal::Removed).await?;
            }

            output::show(json, &restored, |out| {
                writeln!(out, "{}\t{}", restored.spec.name, restored.id)
            })?;
        }
        Command::Backup(command) => run_backup(command, client, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

fn policy(schedule: Option<String>, keep: Option<u16>) -> Result<Option<Policy>> {
    let (Some(schedule), Some(keep)) = (schedule, keep) else {
        return Ok(None);
    };
    let policy = Policy { schedule, keep };
    policy.validate()?;
    Ok(Some(policy))
}

async fn run_backup(command: BackupCommand, client: &Client, json: bool) -> Result<()> {
    match command {
        BackupCommand::Create {
            volume,
            name,
            request,
        } => {
            let request = backup::CreateRequest {
                request_id: request.announce("volume backup", json),
                name,
            };
            let created: Backup = client
                .post(&route::volume_backups(route::selector(&volume)?), &request)
                .await?;
            let taken = wait_for_backup(client, &created).await?;
            output::show(json, &taken, |out| writeln!(out, "{}", taken.id))?;
        }
        BackupCommand::Ls { volume } => {
            let backups: Vec<Backup> = match volume {
                Some(volume) => {
                    client
                        .get(&route::volume_backups(route::selector(&volume)?))
                        .await?
                }
                None => client.get(route::BACKUPS).await?,
            };
            output::show(json, &backups, |out| {
                writeln!(out, "BACKUP\tNAME\tVOLUME\tSTATE\tTAKEN_AT")?;
                for backup in &backups {
                    writeln!(
                        out,
                        "{}\t{}\t{}\t{}\t{}",
                        backup.id,
                        backup.name.as_deref().unwrap_or("-"),
                        backup.volume_name,
                        state_name(&backup.state),
                        backup
                            .taken_at
                            .map_or_else(|| "-".to_owned(), |at| at.to_string())
                    )?;
                }
                Ok(())
            })?;
        }
        BackupCommand::Inspect(args) => {
            let backup: Backup = client
                .get(&route::backup(route::selector(&args.target)?))
                .await?;
            output::describe(json, &backup)?;
        }
        BackupCommand::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("backup removal", json),
            };
            let removed: Backup = client
                .post(&route::backup_remove(route::selector(&target)?), &request)
                .await?;
            output::show(json, &removed, |out| writeln!(out, "{}", removed.id))?;
        }
        BackupCommand::Schedule {
            volume,
            schedule,
            keep,
            off: _,
            request,
        } => {
            let request = PolicyRequest {
                request_id: request.announce("backup schedule", json),
                policy: policy(schedule, keep)?,
            };
            let updated: Volume = client
                .post(
                    &route::volume_backup_policy(route::selector(&volume)?),
                    &request,
                )
                .await?;
            output::show(json, &updated, |out| writeln!(out, "{}", updated.spec.name))?;
        }
    }
    Ok(())
}

fn state_name(state: &backup::State) -> &'static str {
    match state {
        backup::State::Creating => "creating",
        backup::State::Ready => "ready",
        backup::State::Failed { .. } => "failed",
    }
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
