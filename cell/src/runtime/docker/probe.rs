use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::FileTypeExt,
    path::Path,
    time::{Duration, Instant},
};

use bollard::{
    body_full,
    models::{ContainerCreateBody, DeviceRequest, HostConfig, Mount, MountType},
    query_parameters::{
        CreateContainerOptions, CreateImageOptions, ListContainersOptions, LogsOptions,
        RemoveContainerOptions,
    },
};
use cell_protocol::{
    boot::{CONTAINER_CHANNEL, guest_socket, host_socket},
    ports::PROBE,
};
use futures_util::StreamExt;
use hyper::body::Bytes;
use tar::{Builder, EntryType, Header};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::{UnixListener, UnixStream},
    time,
};
use uuid::Uuid;

use super::{AGENT, Client, Docker, Engine, POLL, inspect};
use crate::{
    error::{Error, Result},
    host::{self, private_directory},
};

const IMAGE: &str = "cell-probe:1";
const LABEL: &str = "cell.probe";
const DEADLINE: Duration = Duration::from_secs(30);

const UNREACHABLE: &str =
    "the container cannot reach the host over its channel; the runtime needs --host-uds=all";

impl Engine {
    pub(crate) fn probe(
        &self,
        directory: &Path,
        docker: &Docker,
        runtime: &str,
        gpu: Option<&str>,
    ) -> Result<()> {
        private_directory(directory)?;
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            if entry.file_type()?.is_socket() {
                fs::remove_file(entry.path())?;
            }
        }

        let directory = directory.to_owned();
        let agent = docker.agent.clone();
        let runtime = runtime.to_owned();
        let gpu = gpu.map(str::to_owned);
        self.call(move |client| async move {
            let info = client.info().await?;
            if !info.runtimes.unwrap_or_default().contains_key(&runtime) {
                return Err(Error::internal(format!(
                    "docker has no runtime named {runtime}"
                )));
            }

            let owner = directory.to_string_lossy().into_owned();
            let stale = client
                .list_containers(Some(ListContainersOptions {
                    all: true,
                    filters: Some(HashMap::from([(
                        "label".to_owned(),
                        vec![format!("{LABEL}={owner}")],
                    )])),
                    ..Default::default()
                }))
                .await?;
            for container in stale {
                if let Some(id) = container.id {
                    remove(&client, &id).await?;
                }
            }

            if client.inspect_image(IMAGE).await.is_err() {
                create_image(&client).await?;
            }

            let name = format!("cell-probe-{}", Uuid::new_v4());
            let bind = |source: &Path, target: &str, read_only: bool| Mount {
                target: Some(target.to_owned()),
                source: Some(source.to_string_lossy().into_owned()),
                typ: Some(MountType::BIND),
                read_only: Some(read_only),
                ..Default::default()
            };
            client
                .create_container(
                    Some(CreateContainerOptions {
                        name: Some(name.clone()),
                        ..Default::default()
                    }),
                    ContainerCreateBody {
                        image: Some(IMAGE.to_owned()),
                        entrypoint: Some(
                            [AGENT, "container-probe"]
                                .into_iter()
                                .chain(gpu.as_ref().map(|_| "--gpu"))
                                .map(str::to_owned)
                                .collect(),
                        ),
                        cmd: Some(Vec::new()),
                        user: Some("0:0".to_owned()),
                        labels: Some(HashMap::from([(LABEL.to_owned(), owner)])),
                        host_config: Some(HostConfig {
                            mounts: Some(vec![
                                bind(&agent, AGENT, true),
                                bind(&directory, CONTAINER_CHANNEL, false),
                            ]),
                            network_mode: Some("none".to_owned()),
                            runtime: Some(runtime),
                            device_requests: gpu.map(|device| {
                                vec![DeviceRequest {
                                    driver: Some("cdi".to_owned()),
                                    device_ids: Some(vec![device]),
                                    ..Default::default()
                                }]
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await?;
            let listener = UnixListener::bind(host_socket(&directory, PROBE))?;
            let mut result = Ok(());
            for expected in ["fresh", "kept"] {
                result = exchange(&client, &name, &listener, &directory, expected).await;
                if result.is_err() {
                    break;
                }
            }

            remove(&client, &name).await?;
            result
        })
    }
}

async fn exchange(
    client: &Client,
    name: &str,
    listener: &UnixListener,
    directory: &Path,
    expected: &str,
) -> Result<()> {
    client.start_container(name, None).await?;
    let deadline = Instant::now() + DEADLINE;
    let stream = loop {
        tokio::select! {
            accepted = listener.accept() => break accepted?.0,
            _ = time::sleep(POLL) => {
                let running = inspect(client, name).await?.is_some_and(|state| state.running);
                if !running || Instant::now() >= deadline {
                    let output = output(client, name).await;
                    return Err(Error::internal(if output.is_empty() {
                        UNREACHABLE.to_owned()
                    } else {
                        format!("the probe container failed: {output}")
                    }));
                }
            }
        }
    };
    let mut report = String::new();
    time::timeout(DEADLINE, BufReader::new(stream).read_line(&mut report))
        .await
        .map_err(|_| Error::internal("the probe container did not report"))??;
    match (report.trim(), expected) {
        (found, wanted) if found == wanted => {}
        ("fresh", "kept") => {
            return Err(Error::internal(
                "root filesystem writes do not survive a restart; the runtime needs --overlay2=none",
            ));
        }
        (found, _) => {
            return Err(Error::internal(format!(
                "unexpected probe report: {found:?}"
            )));
        }
    }

    let mut answer = String::new();
    let reached = time::timeout(DEADLINE, async {
        let mut stream = UnixStream::connect(guest_socket(directory, PROBE)).await?;
        stream.read_to_string(&mut answer).await
    })
    .await;
    if !matches!(reached, Ok(Ok(_))) || answer != "ok\n" {
        return Err(Error::internal(
            "the host cannot reach the container over its channel; the runtime needs --host-uds=all",
        ));
    }

    host::poll_until_async(
        deadline.saturating_duration_since(Instant::now()),
        POLL,
        || async {
            Ok::<_, Error>(
                inspect(client, name)
                    .await?
                    .is_none_or(|state| !state.running)
                    .then_some(()),
            )
        },
    )
    .await?
    .ok_or_else(|| Error::internal("the probe container did not exit"))
}

async fn output(client: &Client, name: &str) -> String {
    let mut logs = client.logs(
        name,
        Some(LogsOptions {
            stdout: true,
            stderr: true,
            tail: "5".to_owned(),
            ..Default::default()
        }),
    );
    let mut text = String::new();
    while let Some(Ok(chunk)) = logs.next().await {
        text.push_str(&String::from_utf8_lossy(&chunk.into_bytes()));
    }
    text.lines().last().unwrap_or_default().trim().to_owned()
}

async fn create_image(client: &Client) -> Result<()> {
    let mut builder = Builder::new(Vec::new());
    let mut header = Header::new_gnu();
    header.set_entry_type(EntryType::Directory);
    header.set_path("tmp/")?;
    header.set_mode(0o1777);
    header.set_size(0);
    header.set_cksum();
    builder.append(&header, io::empty())?;
    let (repo, tag) = IMAGE.split_once(':').unwrap_or((IMAGE, "latest"));
    let mut progress = client.create_image(
        Some(CreateImageOptions {
            from_src: Some("-".to_owned()),
            repo: Some(repo.to_owned()),
            tag: Some(tag.to_owned()),
            ..Default::default()
        }),
        Some(body_full(Bytes::from(builder.into_inner()?))),
        None,
    );
    while let Some(item) = progress.next().await {
        let info = item?;
        if let Some(error) = info.error_detail.and_then(|detail| detail.message) {
            return Err(Error::internal(format!(
                "probe image creation failed: {error}"
            )));
        }
    }
    Ok(())
}

async fn remove(client: &Client, name: &str) -> Result<()> {
    client
        .remove_container(
            name,
            Some(RemoveContainerOptions {
                force: true,
                v: true,
                ..Default::default()
            }),
        )
        .await?;
    Ok(())
}
