//! Docker containers whose PID 1 is the guest agent.

use std::{
    collections::HashMap,
    fmt, fs,
    future::Future,
    io,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use bollard::{
    API_DEFAULT_VERSION, Docker as Client,
    errors::Error as DockerError,
    models::{
        ContainerCreateBody, HostConfig, Mount, MountType, SystemInfoCgroupVersionEnum,
        VolumeCreateRequest,
    },
    query_parameters::{
        CreateContainerOptions, ImportImageOptions, KillContainerOptions, ListContainersOptions,
        RemoveContainerOptions, RemoveImageOptions, RemoveVolumeOptions,
    },
};
use cell_image::ContentDigest;
use cell_protocol::boot::{BOOT_FILE, CONTAINER_CHANNEL, CONTAINER_DATA, Platform};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::io::ReaderStream;

use crate::{
    domain::{InstanceId, Isolation, VolumeId},
    host,
    image::ContainerImage,
    runtime::{self, Exit},
    supervisor::{SupervisorConfig, private_directory},
};

const TIMEOUT_SECS: u64 = 120;
const AGENT: &str = "/.cell/agent";
const LOCAL_SOCKET_DIRECTORY: &str = "/run/cell";
const PIDS_LIMIT: i64 = 4096;
const POLL: Duration = Duration::from_millis(50);
const MINIMUM_API: (u32, u32) = (1, 44);
/// Label naming the instance a container belongs to.
pub(crate) const INSTANCE_LABEL: &str = "cell.instance";
/// Label naming the Cell state directory that owns a container, so several
/// Cell nodes can share one Docker host.
pub(crate) const ROOT_LABEL: &str = "cell.root";
/// Label naming the Cell volume a Docker volume backs.
const VOLUME_LABEL: &str = "cell.volume";

/// Host-selected Docker settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Docker {
    /// The Engine API's Unix socket.
    pub socket: PathBuf,
    /// The static guest agent, bind-mounted read-only as each container's PID 1.
    pub agent: PathBuf,
    /// The Docker runtime that runs gVisor instances, once probed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gvisor: Option<String>,
    /// The weakest isolation accepted, so a node meant for untrusted code
    /// cannot run plain `runc` containers by mistake.
    #[serde(default)]
    pub minimum_isolation: Isolation,
}

/// The host directory shared with an instance's container for agent sockets.
pub(crate) fn channel_directory(state: &Path, instance: InstanceId) -> PathBuf {
    state
        .join("instances")
        .join(instance.to_string())
        .join("channel")
}

fn container_name(instance: InstanceId) -> String {
    format!("cell-{instance}")
}

/// The Docker reference of a loaded OCI manifest.
pub(crate) fn image_reference(manifest: &ContentDigest) -> String {
    format!("sha256:{}", manifest.hex())
}

/// Create the container on its first attempt and write this attempt's boot file.
pub(crate) fn prepare(
    state: &Path,
    config: &SupervisorConfig,
    docker: &Docker,
    image: &ContainerImage,
) -> io::Result<()> {
    let channel = channel_directory(state, config.instance);
    private_directory(&channel)?;
    for entry in fs::read_dir(&channel)? {
        let entry = entry?;
        if entry.file_type()?.is_socket() || entry.file_name() == BOOT_FILE {
            fs::remove_file(entry.path())?;
        }
    }
    host::atomic_json(
        &channel.join(BOOT_FILE),
        &runtime::boot_config(config, Platform::Container)?,
    )?;
    let reference = image_reference(&image.manifest);
    let name = container_name(config.instance);
    let archive = image.archive.clone();
    let manifest = image.manifest.clone();
    let body = spec(state, config, docker, &reference, &channel)?;
    let require_existing = config.require_existing_disk;
    call(&docker.socket, move |client| async move {
        if let Some(existing) = inspect(&client, &name).await? {
            if existing.running {
                return Err(io::Error::other(
                    "container is still running from an earlier attempt",
                ));
            }
            return Ok(());
        }
        if require_existing {
            return Err(io::Error::other(
                "retained instance container is missing; refusing to create an empty replacement",
            ));
        }
        if client.inspect_image(&reference).await.is_err() {
            load_archive(&client, &archive, &manifest).await?;
        }
        client
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(name),
                    ..Default::default()
                }),
                body,
            )
            .await
            .map_err(io::Error::other)?;
        Ok(())
    })
}

/// The container configuration. Nothing in it comes from a request except the
/// instance's own resolved specification. The agent's state is an anonymous
/// volume, so it lives exactly as long as the container.
pub(crate) fn spec(
    state: &Path,
    config: &SupervisorConfig,
    docker: &Docker,
    image: &str,
    channel: &Path,
) -> io::Result<ContainerCreateBody> {
    let bind = |source: &Path, target: &str, read_only: bool| Mount {
        target: Some(target.to_owned()),
        source: Some(source.to_string_lossy().into_owned()),
        typ: Some(MountType::BIND),
        read_only: Some(read_only),
        ..Default::default()
    };
    let resources = &config.spec.resources;
    let memory = i64::from(resources.memory_mib) * 1024 * 1024;
    let runtime = match config.spec.isolation {
        Isolation::Standard => None,
        Isolation::Gvisor => Some(docker.gvisor.clone().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "this worker has no working gvisor runtime",
            )
        })?),
    };
    Ok(ContainerCreateBody {
        image: Some(image.to_owned()),
        entrypoint: Some(vec![AGENT.to_owned()]),
        cmd: Some(Vec::new()),
        user: Some("0:0".to_owned()),
        working_dir: Some("/".to_owned()),
        env: Some(Vec::new()),
        labels: Some(HashMap::from([
            (INSTANCE_LABEL.to_owned(), config.instance.to_string()),
            (ROOT_LABEL.to_owned(), state.to_string_lossy().into_owned()),
        ])),
        network_disabled: Some(true),
        host_config: Some(HostConfig {
            mounts: Some(
                vec![
                    bind(&docker.agent, AGENT, true),
                    bind(channel, CONTAINER_CHANNEL, false),
                    Mount {
                        target: Some(CONTAINER_DATA.to_owned()),
                        typ: Some(MountType::VOLUME),
                        ..Default::default()
                    },
                ]
                .into_iter()
                .chain(config.spec.mounts.iter().map(|mount| Mount {
                    target: Some(mount.target.clone()),
                    source: Some(volume_name(mount.volume)),
                    typ: Some(MountType::VOLUME),
                    read_only: Some(mount.read_only),
                    ..Default::default()
                }))
                .collect(),
            ),
            tmpfs: Some(HashMap::from([(
                LOCAL_SOCKET_DIRECTORY.to_owned(),
                "mode=0755,size=64k,nodev,nosuid,noexec".to_owned(),
            )])),
            network_mode: Some("none".to_owned()),
            nano_cpus: Some(i64::from(resources.vcpus) * 1_000_000_000),
            memory: Some(memory),
            memory_swap: Some(memory),
            pids_limit: Some(PIDS_LIMIT),
            cap_drop: Some(vec!["NET_RAW".to_owned()]),
            security_opt: Some(vec!["no-new-privileges".to_owned()]),
            init: Some(false),
            runtime,
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// Start the instance's container for one attempt.
pub(crate) fn start(config: &SupervisorConfig, docker: &Docker) -> io::Result<Container> {
    let name = container_name(config.instance);
    let pid = call(&docker.socket, move |client| async move {
        client
            .start_container(&name, None)
            .await
            .map_err(io::Error::other)?;
        let state = inspect(&client, &name)
            .await?
            .ok_or_else(|| io::Error::other("started container disappeared"))?;
        Ok(state.pid)
    })?;
    Ok(Container {
        socket: docker.socket.clone(),
        name: container_name(config.instance),
        pid,
    })
}

/// Whether an instance's container exists.
pub(crate) fn exists(socket: &Path, instance: InstanceId) -> io::Result<bool> {
    let name = container_name(instance);
    call(socket, move |client| async move {
        Ok(inspect(&client, &name).await?.is_some())
    })
}

/// Kill an instance's container whose supervisor can no longer stop it.
pub(crate) fn kill(socket: &Path, instance: InstanceId) -> io::Result<()> {
    Container {
        socket: socket.to_owned(),
        name: container_name(instance),
        pid: 0,
    }
    .kill()
}

/// Remove an instance's container, if any, with its writable layer.
pub(crate) fn remove(socket: &Path, instance: InstanceId) -> io::Result<()> {
    let name = container_name(instance);
    call(socket, move |client| async move {
        match client
            .remove_container(
                &name,
                Some(RemoveContainerOptions {
                    force: true,
                    v: true,
                    ..Default::default()
                }),
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(error) if not_found(&error) => Ok(()),
            Err(error) => Err(io::Error::other(error)),
        }
    })
}

/// Instances that have a container owned by the Cell state directory `state`.
pub(crate) fn instances(socket: &Path, state: &Path) -> io::Result<Vec<InstanceId>> {
    let owner = format!("{ROOT_LABEL}={}", state.to_string_lossy());
    call(socket, move |client| async move {
        let containers = client
            .list_containers(Some(ListContainersOptions {
                all: true,
                filters: Some(HashMap::from([(
                    "label".to_owned(),
                    vec![INSTANCE_LABEL.to_owned(), owner],
                )])),
                ..Default::default()
            }))
            .await
            .map_err(io::Error::other)?;
        Ok(containers
            .into_iter()
            .filter_map(|container| container.labels?.get(INSTANCE_LABEL)?.parse().ok())
            .collect())
    })
}

/// Load an OCI archive and check that Docker holds the expected manifest.
async fn load_archive(client: &Client, archive: &Path, manifest: &ContentDigest) -> io::Result<()> {
    let reference = image_reference(manifest);
    let file = tokio::fs::File::open(archive).await?;
    let mut progress =
        client.import_image_stream(ImportImageOptions::default(), ReaderStream::new(file), None);
    while let Some(item) = progress.next().await {
        let info = item.map_err(io::Error::other)?;
        if let Some(error) = info.error_detail.and_then(|detail| detail.message) {
            return Err(io::Error::other(format!(
                "docker image load failed: {error}"
            )));
        }
    }
    client.inspect_image(&reference).await.map_err(|error| {
        io::Error::other(format!(
            "docker did not load the expected manifest {reference}: {error}"
        ))
    })?;
    Ok(())
}

/// Check that a gVisor runtime is registered with the arguments Cell needs:
/// Unix sockets in bind mounts for the channel, and no root filesystem
/// overlay, so stop and start keep files. The startup probe is the proof.
pub(crate) fn gvisor_arguments(socket: &Path, runtime: &str) -> io::Result<String> {
    let runtime = runtime.to_owned();
    call(socket, move |client| async move {
        let info = client.info().await.map_err(io::Error::other)?;
        let registered = info
            .runtimes
            .unwrap_or_default()
            .remove(&runtime)
            .ok_or_else(|| io::Error::other(format!("docker has no runtime named {runtime}")))?;
        let arguments = registered.runtime_args.unwrap_or_default();
        let missing: Vec<_> = ["--host-uds=all", "--overlay2=none"]
            .into_iter()
            .filter(|wanted| !arguments.iter().any(|argument| argument == wanted))
            .collect();
        if missing.is_empty() {
            Ok(format!("{runtime} runs with {}", arguments.join(" ")))
        } else {
            Err(io::Error::other(format!(
                "{runtime} lacks {}",
                missing.join(" and ")
            )))
        }
    })
}

/// Describe the Docker engine, or say why Cell cannot use it.
pub(crate) fn engine(socket: &Path) -> io::Result<String> {
    call(socket, |client| async move {
        let version = client.version().await.map_err(io::Error::other)?;
        let info = client.info().await.map_err(io::Error::other)?;
        let api = version.api_version.unwrap_or_default();
        let supported = api
            .split_once('.')
            .and_then(|(major, minor)| {
                Some((major.parse::<u32>().ok()?, minor.parse::<u32>().ok()?))
            })
            .is_some_and(|version| version >= MINIMUM_API);
        if !supported {
            return Err(io::Error::other(format!(
                "docker engine API {api} is older than {}.{}",
                MINIMUM_API.0, MINIMUM_API.1
            )));
        }
        if info.cgroup_version != Some(SystemInfoCgroupVersionEnum::_2) {
            return Err(io::Error::other("docker engine does not use cgroup v2"));
        }
        Ok(format!(
            "docker {} with API {api} and cgroup v2",
            version.version.unwrap_or_default()
        ))
    })
}

fn forgotten_images(state: &Path) -> PathBuf {
    state.join("docker-images")
}

/// Record that Cell no longer needs the prepared image `id`; the worker removes
/// it from Docker once no container uses it.
pub(crate) fn forget_image(state: &Path, id: &str, manifest: &ContentDigest) -> io::Result<()> {
    let directory = forgotten_images(state);
    private_directory(&directory)?;
    fs::write(directory.join(id), manifest.to_string())
}

/// Remove forgotten images that no container uses and Cell has not prepared again.
pub(crate) fn collect_images(socket: &Path, state: &Path) -> io::Result<()> {
    let directory = forgotten_images(state);
    let entries = match fs::read_dir(&directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let prepared = state
            .join("images")
            .join(entry.file_name())
            .join("prepared.json")
            .try_exists()?;
        let removed = prepared || {
            let manifest: ContentDigest = fs::read_to_string(entry.path())?
                .parse()
                .map_err(io::Error::other)?;
            let reference = image_reference(&manifest);
            call(socket, move |client| async move {
                match client
                    .remove_image(&reference, None::<RemoveImageOptions>, None)
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(error) if not_found(&error) => Ok(true),
                    Err(error) if conflict(&error) => Ok(false),
                    Err(error) => Err(io::Error::other(error)),
                }
            })?
        };
        if removed {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

fn volume_name(id: VolumeId) -> String {
    format!("cell-volume-{id}")
}

/// Create the Docker volume backing a Cell volume, if it does not exist yet.
pub(crate) fn create_volume(socket: &Path, state: &Path, id: VolumeId) -> io::Result<()> {
    let options = VolumeCreateRequest {
        name: Some(volume_name(id)),
        labels: Some(HashMap::from([
            (VOLUME_LABEL.to_owned(), id.to_string()),
            (ROOT_LABEL.to_owned(), state.to_string_lossy().into_owned()),
        ])),
        ..Default::default()
    };
    call(socket, move |client| async move {
        client
            .create_volume(options)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    })
}

/// Remove a Cell volume's Docker volume. Returns false while a container still
/// uses it.
pub(crate) fn remove_volume(socket: &Path, id: VolumeId) -> io::Result<bool> {
    let name = volume_name(id);
    call(socket, move |client| async move {
        match client
            .remove_volume(&name, None::<RemoveVolumeOptions>)
            .await
        {
            Ok(()) => Ok(true),
            Err(error) if not_found(&error) => Ok(true),
            Err(error) if conflict(&error) => Ok(false),
            Err(error) => Err(io::Error::other(error)),
        }
    })
}

/// Whether a Cell volume has its Docker volume.
pub(crate) fn volume_exists(socket: &Path, id: VolumeId) -> io::Result<bool> {
    let name = volume_name(id);
    call(socket, move |client| async move {
        match client.inspect_volume(&name).await {
            Ok(_) => Ok(true),
            Err(error) if not_found(&error) => Ok(false),
            Err(error) => Err(io::Error::other(error)),
        }
    })
}

/// Check that the Engine API answers.
pub(crate) fn ping(socket: &Path) -> io::Result<()> {
    call(socket, |client| async move {
        client.ping().await.map_err(io::Error::other)?;
        Ok(())
    })
}

/// One container started for an attempt.
pub(crate) struct Container {
    socket: PathBuf,
    name: String,
    pid: u32,
}

impl Container {
    /// The host PID of the container's init process, the guest agent.
    pub(crate) fn id(&self) -> u32 {
        self.pid
    }

    pub(crate) fn try_wait(&mut self) -> io::Result<Option<Exit>> {
        let name = self.name.clone();
        let state = call(&self.socket, move |client| async move {
            inspect(&client, &name).await
        })?;
        Ok(match state {
            Some(state) if state.running => None,
            Some(state) => Some(Exit::code(state.exit_code)),
            None => Some(Exit::code(None)),
        })
    }

    pub(crate) fn kill(&mut self) -> io::Result<()> {
        let name = self.name.clone();
        call(&self.socket, move |client| async move {
            match client
                .kill_container(
                    &name,
                    Some(KillContainerOptions {
                        signal: "SIGKILL".to_owned(),
                    }),
                )
                .await
            {
                Ok(()) => Ok(()),
                Err(error) if not_found(&error) || conflict(&error) => Ok(()),
                Err(error) => Err(io::Error::other(error)),
            }
        })
    }

    pub(crate) fn wait(&mut self) -> io::Result<Exit> {
        let deadline = Instant::now() + Duration::from_secs(TIMEOUT_SECS);
        loop {
            if let Some(exit) = self.try_wait()? {
                return Ok(exit);
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "container did not exit",
                ));
            }
            thread::sleep(POLL);
        }
    }
}

impl fmt::Debug for Container {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Container")
            .field("name", &self.name)
            .field("pid", &self.pid)
            .finish()
    }
}

struct State {
    running: bool,
    pid: u32,
    exit_code: Option<i32>,
}

async fn inspect(client: &Client, name: &str) -> io::Result<Option<State>> {
    match client.inspect_container(name, None).await {
        Ok(response) => {
            let state = response.state.unwrap_or_default();
            Ok(Some(State {
                running: state.running.unwrap_or(false),
                pid: state
                    .pid
                    .and_then(|pid| u32::try_from(pid).ok())
                    .unwrap_or(0),
                exit_code: state.exit_code.and_then(|code| i32::try_from(code).ok()),
            }))
        }
        Err(error) if not_found(&error) => Ok(None),
        Err(error) => Err(io::Error::other(error)),
    }
}

fn not_found(error: &DockerError) -> bool {
    matches!(
        error,
        DockerError::DockerResponseServerError {
            status_code: 404,
            ..
        }
    )
}

/// The request conflicts with the object's state, such as an image still in use
/// or a container that is not running.
fn conflict(error: &DockerError) -> bool {
    matches!(
        error,
        DockerError::DockerResponseServerError {
            status_code: 409,
            ..
        }
    )
}

/// Run one Engine API exchange on its own thread and runtime, so synchronous
/// supervisors and async callers can both use it.
fn call<T, F>(socket: &Path, exchange: impl FnOnce(Client) -> F + Send + 'static) -> io::Result<T>
where
    T: Send + 'static,
    F: Future<Output = io::Result<T>>,
{
    let socket = socket.to_string_lossy().into_owned();
    thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async move {
                let client = Client::connect_with_unix(&socket, TIMEOUT_SECS, API_DEFAULT_VERSION)
                    .map_err(io::Error::other)?;
                exchange(client).await
            })
    })
    .join()
    .map_err(|_| io::Error::other("docker client thread panicked"))?
}

mod probe;
pub(crate) use probe::probe;

#[cfg(test)]
mod tests;
