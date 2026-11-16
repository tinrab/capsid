use std::{
    io::{self, Write},
    process::ExitCode,
    time::{Duration, Instant},
};

use cell::{client::Client, domain::RequestId};

use super::{Commands, VolumeCommands, output, print_json};

pub(crate) async fn run(command: Commands, client: Client) -> io::Result<ExitCode> {
    match command {
        Commands::Volume { command } => match command {
            VolumeCommands::Create {
                name,
                node,
                size,
                uid,
                gid,
                filesystem,
                runtime,
                request_id,
                json,
            } => {
                let request_id = request_id.unwrap_or_else(RequestId::new);
                eprintln!("volume request {request_id}");
                let spec = cell::volume::VolumeSpec {
                    name,
                    size_mib: size,
                    uid,
                    gid,
                    filesystem,
                    runtime,
                };
                spec.validate()?;
                let volume: cell::volume::Volume = client
                    .post(
                        "/v1/volumes",
                        &cell::volume::CreateRequest {
                            request_id,
                            spec,
                            worker: node,
                        },
                    )
                    .await?;
                let volume = wait_volume(&client, volume, false).await?;
                if json {
                    print_json(&volume)?;
                } else {
                    writeln!(output::stdout(), "{}", volume.spec.name)?;
                }
            }
            VolumeCommands::Ls { json } => {
                let volumes: Vec<cell::volume::Volume> = client.get("/v1/volumes").await?;
                if json {
                    print_json(&volumes)?;
                } else {
                    writeln!(output::stdout(), "NAME\tSIZE_MIB\tSTATE\tVOLUME")?;
                    for volume in volumes {
                        writeln!(
                            output::stdout(),
                            "{}\t{}\t{:?}\t{}",
                            volume.spec.name,
                            volume.spec.size_mib,
                            volume.state,
                            volume.id
                        )?;
                    }
                }
            }
            VolumeCommands::Inspect { target } => {
                let volume: cell::volume::Inspection = client.get(&volume_path(&target)?).await?;
                print_json(&volume)?;
            }
            VolumeCommands::Rm { target, request_id } => {
                let request_id = request_id.unwrap_or_else(RequestId::new);
                eprintln!("volume removal request {request_id}");
                let volume: cell::volume::Volume = client
                    .post(
                        &format!("{}/remove", volume_path(&target)?),
                        &cell::domain::IdempotentRequest { request_id },
                    )
                    .await?;
                let removed = wait_volume(&client, volume, true).await?;
                writeln!(output::stdout(), "{}", removed.spec.name)?;
            }
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid command group",
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn volume_path(target: &str) -> io::Result<String> {
    cell::domain::SELECTOR.validate(target)?;
    Ok(format!("/v1/volumes/{target}"))
}

pub(crate) async fn wait_volume(
    client: &Client,
    mut volume: cell::volume::Volume,
    removing: bool,
) -> io::Result<cell::volume::Volume> {
    let deadline = Instant::now() + Duration::from_secs(200);
    loop {
        match &volume.state {
            cell::volume::VolumeState::Ready if !removing => return Ok(volume),
            cell::volume::VolumeState::Removed if removing => return Ok(volume),
            cell::volume::VolumeState::Failed { reason } => {
                return Err(io::Error::other(reason.clone()));
            }
            cell::volume::VolumeState::Removed => {
                return Err(io::Error::other(
                    "volume was removed; the original request cannot create a replacement",
                ));
            }
            _ => {}
        }

        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "volume operation remains pending; inspect the volume and retry the original request ID",
            ));
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
        let inspection: cell::volume::Inspection =
            client.get(&volume_path(&volume.id.to_string())?).await?;
        if matches!(
            inspection.ownership,
            cell::volume::Ownership::Uncertain { .. }
        ) {
            return Err(io::Error::other(
                "volume ownership is uncertain after an unobserved spawn; the disk remains fenced until a host reboot proves that the child terminated; inspect the volume before retrying",
            ));
        }

        volume = inspection.volume;
    }
}
