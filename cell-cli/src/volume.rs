use std::{io::Write, process::ExitCode, time::Duration};

use cell::{
    client::{Client, route},
    error::{Error, Result},
    volume::{
        CreateRequest, Filesystem, Inspection, Ownership, Volume, VolumeSpec, VolumeState,
        parse_size,
    },
};
use cell_model::{IdempotentRequest, NodeId, Runtime};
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
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Goal {
    Ready,

    Removed,
}

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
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
            let spec = VolumeSpec {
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
                .get(&route::select(route::VOLUMES, &args.target)?)
                .await?;
            output::print_json(&volume)?;
        }
        Command::Rm { target, request } => {
            let path = format!("{}/remove", route::select(route::VOLUMES, &target)?);
            let request = IdempotentRequest {
                request_id: request.announce("volume removal", json),
            };
            let volume: Volume = client.post(&path, &request).await?;
            let removed = wait_for(client, &volume, Goal::Removed).await?;
            output::show(json, &removed, |out| writeln!(out, "{}", removed.spec.name))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn wait_for(client: &Client, volume: &Volume, goal: Goal) -> Result<Volume> {
    if let Some(result) = settled(volume, goal) {
        return result.map(|()| volume.clone());
    }

    let path = route::item(route::VOLUMES, volume.id);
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
        (VolumeState::Ready, Goal::Ready) | (VolumeState::Removed, Goal::Removed) => Some(Ok(())),
        (VolumeState::Failed { reason }, _) => Some(Err(Error::internal(reason.clone()))),
        (VolumeState::Removed, Goal::Ready) => Some(Err(Error::conflict(
            "volume was removed; the original request cannot create a replacement",
        ))),
        _ => None,
    }
}
