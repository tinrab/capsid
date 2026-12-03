use std::{io::Write, process::ExitCode, time::Duration};

use cell::error::{Error, Result};
use cell_client::Client;
use cell_model::{
    IdempotentRequest, NodeId, Runtime, Validate,
    api::route,
    relocation::MoveRequest,
    volume::{CreateRequest, Filesystem, Inspection, Ownership, Spec, State, Volume, parse_size},
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output, wait,
};

const TIMEOUT: Duration = Duration::from_secs(200);

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(long)]
        node: Option<NodeId>,

        #[arg(long, value_parser = parse_size)]
        size: u64,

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
            uid,
            gid,
            filesystem,
            runtime,
            request,
        } => {
            let request_id = request.announce("volume", json);
            let spec = Spec {
                name: name.parse()?,
                size_mib: size,
                uid,
                gid,
                filesystem,
                runtime,
            };
            spec.validate()?;
            let request = CreateRequest {
                request_id,
                spec,
                worker: node,
            };
            let volume: Volume = client.post(route::VOLUMES, &request).await?;
            let volume = wait_for(client, &volume, Goal::Ready).await?;
            output::show(json, &volume, |out| writeln!(out, "{}", volume.spec.name))?;
        }
        Command::Ls => {
            let volumes: Vec<Volume> = client.get(route::VOLUMES).await?;
            output::show(json, &volumes, |out| {
                writeln!(out, "NAME\tSIZE_MIB\tSTATE\tVOLUME")?;
                for volume in &volumes {
                    writeln!(
                        out,
                        "{}\t{}\t{:?}\t{}",
                        volume.spec.name, volume.spec.size_mib, volume.state, volume.id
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
    }
    Ok(ExitCode::SUCCESS)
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
        (State::Removed, Goal::Ready) => Some(Err(Error::conflict(
            "volume was removed; the original request cannot create a replacement",
        ))),
        _ => None,
    }
}
