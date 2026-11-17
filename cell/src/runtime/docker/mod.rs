use std::{
    collections::HashMap,
    fmt,
    fs::{self, OpenOptions},
    future::Future,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    sync::{LazyLock, mpsc},
    time::Duration,
};

use bollard::{
    API_DEFAULT_VERSION, Docker as Client,
    errors::Error as DockerError,
    models::{
        ContainerCreateBody, DeviceRequest, HostConfig, Mount, MountType,
        SystemInfoCgroupVersionEnum, VolumeCreateRequest,
    },
    query_parameters::{
        CreateContainerOptions, ImportImageOptions, KillContainerOptions, ListContainersOptions,
        RemoveContainerOptions, RemoveImageOptions, RemoveVolumeOptions,
    },
};
use cell_model::{InstanceId, Isolation, PendingReason, VolumeId};
use cell_protocol::{
    ContentDigest, ErrorReport,
    boot::{BOOT_FILE, CONTAINER_CHANNEL, CONTAINER_DATA, Platform},
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::io::ReaderStream;

use crate::{
    error::{Error, Result},
    host::{self, IgnoreNotFound},
    image::ContainerImage,
    runtime::{self, Exit, LaunchSpec},
};

const TIMEOUT: Duration = Duration::from_secs(120);
const AGENT: &str = "/.cell/agent";
const LOCAL_SOCKET_DIRECTORY: &str = "/run/cell";
const PIDS_LIMIT: i64 = 4096;
const POLL: Duration = Duration::from_millis(50);
const GPU_KIND: &str = "nvidia.com/gpu";
const MINIMUM_API: (u32, u32) = (1, 44);

pub(crate) const INSTANCE_LABEL: &str = "cell.instance";

pub(crate) const ROOT_LABEL: &str = "cell.root";

const VOLUME_LABEL: &str = "cell.volume";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Docker {
    pub socket: PathBuf,

    pub agent: PathBuf,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gvisor: Option<String>,

    #[serde(default)]
    pub minimum_isolation: Isolation,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gvisor_gpu: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gpus: Vec<String>,
}

impl Docker {
    pub fn create(socket: PathBuf, guest_assets: &Path) -> Result<Self> {
        Ok(Self {
            socket,
            agent: crate::preparation::guest_agent(guest_assets)?,
            gvisor: None,
            minimum_isolation: Isolation::default(),
            gvisor_gpu: None,
            gpus: Vec::new(),
        })
    }
}

pub(crate) fn channel_directory(state: &Path, instance: InstanceId) -> PathBuf {
    state
        .join("instances")
        .join(instance.to_string())
        .join("channel")
}

fn container_name(instance: InstanceId) -> String {
    format!("cell-{instance}")
}

pub(crate) fn image_reference(manifest: &ContentDigest) -> String {
    format!("sha256:{}", manifest.hex())
}

#[derive(Clone)]
pub(crate) struct Engine {
    client: Client,
}

impl Engine {
    pub(crate) fn connect(socket: &Path) -> Result<Self> {
        let socket = socket.to_string_lossy().into_owned();
        let client = block_on(async move {
            Ok(Client::connect_with_unix(
                &socket,
                TIMEOUT.as_secs(),
                API_DEFAULT_VERSION,
            )?)
        })?;
        Ok(Self { client })
    }

    fn call<T, F>(&self, exchange: impl FnOnce(Client) -> F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        block_on(exchange(self.client.clone()))
    }

    pub(crate) fn prepare(
        &self,
        state: &Path,
        launch: &LaunchSpec<'_>,
        docker: &Docker,
        image: &ContainerImage,
    ) -> Result<()> {
        let channel = channel_directory(state, launch.instance);
        host::private_directory(&channel)?;
        for entry in fs::read_dir(&channel)? {
            let entry = entry?;
            if entry.file_type()?.is_socket() || entry.file_name() == BOOT_FILE {
                fs::remove_file(entry.path())?;
            }
        }

        host::atomic_json(
            &channel.join(BOOT_FILE),
            &runtime::boot_config(launch, Platform::Container)?,
        )?;
        let reference = image_reference(&image.manifest);
        let name = container_name(launch.instance);
        let archive = image.archive.clone();
        let manifest = image.manifest.clone();
        let mut body = spec(state, launch, docker, &reference, &channel)?;
        let require_existing = launch.require_existing_disk;
        let gpus = usize::from(launch.spec.resources.gpus);
        let available = docker.gpus.clone();
        let lock = state.join("docker-gpus.lock");
        let owner = format!("{ROOT_LABEL}={}", state.to_string_lossy());
        self.call(move |client| async move {
        if let Some(existing) = inspect(&client, &name).await? {
            if existing.running {
                return Err(Error::internal(
                    "container is still running from an earlier attempt",
                ));
            }
            return Ok(());
        }

        if require_existing {
            return Err(Error::internal(
                "retained instance container is missing; refusing to create an empty replacement",
            ));
        }

        if client.inspect_image(&reference).await.is_err() {
            load_archive(&client, &archive, &manifest).await?;
        }

        // Concurrent supervisors must not hand one GPU to two containers.
        let _assignment = if gpus > 0 {
            let lock = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&lock)?;
            lock.lock()?;
            let assigned = assigned_gpus(&client, &owner).await?;
            let free: Vec<_> = available
                .into_iter()
                .filter(|device| !assigned.contains(device))
                .take(gpus)
                .collect();
            if free.len() < gpus {
                return Err(Error::from(PendingReason::GpuCapacity));
            }

            if let Some(host) = &mut body.host_config {
                host.device_requests = Some(vec![DeviceRequest {
                    driver: Some("cdi".to_owned()),
                    device_ids: Some(free),
                    ..Default::default()
                }]);
            }
            Some(lock)
        } else {
            None
        };
        client
            .create_container(
                Some(CreateContainerOptions {
                    name: Some(name),
                    ..Default::default()
                }),
                body,
            )
            .await
            ?;
        Ok(())
    })
    }
}

pub(crate) fn spec(
    state: &Path,
    launch: &LaunchSpec<'_>,
    docker: &Docker,
    image: &str,
    channel: &Path,
) -> Result<ContainerCreateBody> {
    let bind = |source: &Path, target: &str, read_only: bool| Mount {
        target: Some(target.to_owned()),
        source: Some(source.to_string_lossy().into_owned()),
        typ: Some(MountType::BIND),
        read_only: Some(read_only),
        ..Default::default()
    };
    let resources = &launch.spec.resources;
    let memory = i64::from(resources.memory_mib) * 1024 * 1024;
    let unsupported = |message| Error::unsupported(message);
    let runtime = match (launch.spec.isolation, resources.gpus) {
        (Isolation::Standard, _) => None,
        (Isolation::Gvisor, 0) => Some(
            docker
                .gvisor
                .clone()
                .ok_or_else(|| unsupported("this worker has no working gvisor runtime"))?,
        ),
        (Isolation::Gvisor, _) => Some(
            docker
                .gvisor_gpu
                .clone()
                .ok_or_else(|| unsupported("this worker has no working gvisor GPU runtime"))?,
        ),
    };
    Ok(ContainerCreateBody {
        image: Some(image.to_owned()),
        entrypoint: Some(vec![AGENT.to_owned()]),
        cmd: Some(Vec::new()),
        user: Some("0:0".to_owned()),
        working_dir: Some("/".to_owned()),
        env: Some(Vec::new()),
        labels: Some(HashMap::from([
            (INSTANCE_LABEL.to_owned(), launch.instance.to_string()),
            (ROOT_LABEL.to_owned(), state.to_string_lossy().into_owned()),
        ])),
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
                .chain(launch.spec.mounts.iter().map(|mount| Mount {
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

impl Engine {
    pub(crate) fn start(&self, instance: InstanceId) -> Result<Container> {
        let name = container_name(instance);
        let pid = self.call(move |client| async move {
            client.start_container(&name, None).await?;
            let state = inspect(&client, &name)
                .await?
                .ok_or_else(|| Error::internal("started container disappeared"))?;
            Ok(state.pid)
        })?;
        Ok(Container {
            engine: self.clone(),
            name: container_name(instance),
            pid,
        })
    }

    pub(crate) fn exists(&self, instance: InstanceId) -> Result<bool> {
        let name = container_name(instance);
        self.call(move |client| async move { Ok(inspect(&client, &name).await?.is_some()) })
    }

    pub(crate) fn kill(&self, instance: InstanceId) -> Result<()> {
        Container {
            engine: self.clone(),
            name: container_name(instance),
            pid: 0,
        }
        .kill()
    }

    pub(crate) fn remove(&self, instance: InstanceId) -> Result<()> {
        let name = container_name(instance);
        self.call(move |client| async move {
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
                Err(error) => Err(error.into()),
            }
        })
    }

    pub(crate) fn gpus(&self) -> Result<Vec<String>> {
        self.call(|client| async move {
            let info = client.info().await?;
            let mut gpus: Vec<_> = info
                .discovered_devices
                .unwrap_or_default()
                .into_iter()
                .filter(|device| device.source.as_deref() == Some("cdi"))
                .filter_map(|device| device.id)
                .filter(|id| {
                    id.split_once('=')
                        .is_some_and(|(kind, name)| kind == GPU_KIND && name != "all")
                })
                .collect();
            gpus.sort();
            Ok(gpus)
        })
    }
}

async fn assigned_gpus(client: &Client, owner: &str) -> Result<Vec<String>> {
    let containers = client
        .list_containers(Some(ListContainersOptions {
            all: true,
            filters: Some(HashMap::from([(
                "label".to_owned(),
                vec![owner.to_owned()],
            )])),
            ..Default::default()
        }))
        .await?;
    let mut assigned = Vec::new();
    for container in containers {
        let Some(id) = container.id else { continue };
        let details = match client.inspect_container(&id, None).await {
            Ok(details) => details,
            Err(error) if not_found(&error) => continue,
            Err(error) => return Err(error.into()),
        };
        assigned.extend(
            details
                .host_config
                .and_then(|host| host.device_requests)
                .into_iter()
                .flatten()
                .filter(|request| request.driver.as_deref() == Some("cdi"))
                .flat_map(|request| request.device_ids.unwrap_or_default()),
        );
    }
    Ok(assigned)
}

impl Engine {
    pub(crate) fn instances(&self, state: &Path) -> Result<Vec<InstanceId>> {
        let owner = format!("{ROOT_LABEL}={}", state.to_string_lossy());
        self.call(move |client| async move {
            let containers = client
                .list_containers(Some(ListContainersOptions {
                    all: true,
                    filters: Some(HashMap::from([(
                        "label".to_owned(),
                        vec![INSTANCE_LABEL.to_owned(), owner],
                    )])),
                    ..Default::default()
                }))
                .await?;
            Ok(containers
                .into_iter()
                .filter_map(|container| container.labels?.get(INSTANCE_LABEL)?.parse().ok())
                .collect())
        })
    }
}

async fn load_archive(client: &Client, archive: &Path, manifest: &ContentDigest) -> Result<()> {
    let reference = image_reference(manifest);
    let file = tokio::fs::File::open(archive).await?;
    let mut progress =
        client.import_image_stream(ImportImageOptions::default(), ReaderStream::new(file), None);
    while let Some(item) = progress.next().await {
        let info = item?;
        if let Some(error) = info.error_detail.and_then(|detail| detail.message) {
            return Err(Error::internal(format!(
                "docker image load failed: {error}"
            )));
        }
    }

    client.inspect_image(&reference).await.map_err(|error| {
        Error::internal(format!(
            "docker did not load the expected manifest {reference}: {}",
            error.report()
        ))
    })?;
    Ok(())
}

impl Engine {
    pub(crate) fn gvisor_arguments(&self, runtime: &str, gpu: bool) -> Result<String> {
        let runtime = runtime.to_owned();
        let host_driver = if gpu { Some(nvidia_driver()?) } else { None };
        self.call(move |client| async move {
            let info = client.info().await?;
            let registered = info
                .runtimes
                .unwrap_or_default()
                .remove(&runtime)
                .ok_or_else(|| Error::internal(format!("docker has no runtime named {runtime}")))?;
            let arguments = registered.runtime_args.unwrap_or_default();
            let missing: Vec<_> = ["--host-uds=all", "--overlay2=none"]
                .into_iter()
                .chain(host_driver.as_ref().map(|_| "--nvproxy"))
                .filter(|wanted| !arguments.iter().any(|argument| argument == wanted))
                .collect();
            if !missing.is_empty() {
                return Err(Error::internal(format!(
                    "{runtime} lacks {}",
                    missing.join(" and ")
                )));
            }

            let pinned = arguments
                .iter()
                .find_map(|argument| argument.strip_prefix("--nvproxy-driver-version="));
            if let (Some(host), Some(pinned)) = (&host_driver, pinned)
                && host != pinned
            {
                return Err(Error::internal(format!(
                    "{runtime} pins NVIDIA driver {pinned}, but the host runs {host}"
                )));
            }
            Ok(format!("{runtime} runs with {}", arguments.join(" ")))
        })
    }

    pub(crate) fn describe(&self) -> Result<String> {
        self.call(|client| async move {
            let version = client.version().await?;
            let info = client.info().await?;
            let api = version.api_version.unwrap_or_default();
            let supported = api
                .split_once('.')
                .and_then(|(major, minor)| {
                    Some((major.parse::<u32>().ok()?, minor.parse::<u32>().ok()?))
                })
                .is_some_and(|version| version >= MINIMUM_API);
            if !supported {
                return Err(Error::internal(format!(
                    "docker engine API {api} is older than {}.{}",
                    MINIMUM_API.0, MINIMUM_API.1
                )));
            }

            if info.cgroup_version != Some(SystemInfoCgroupVersionEnum::_2) {
                return Err(Error::internal("docker engine does not use cgroup v2"));
            }
            Ok(format!(
                "docker {} with API {api} and cgroup v2",
                version.version.unwrap_or_default()
            ))
        })
    }

    pub(crate) fn collect_images(&self, state: &Path) -> Result<()> {
        let directory = forgotten_images(state);
        let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
            return Ok(());
        };
        for entry in entries {
            let entry = entry?;
            let prepared = state
                .join("images")
                .join(entry.file_name())
                .join("prepared.json")
                .try_exists()?;
            let removed = prepared || {
                let manifest: ContentDigest = fs::read_to_string(entry.path())?.parse()?;
                let reference = image_reference(&manifest);
                self.call(move |client| async move {
                    match client
                        .remove_image(&reference, None::<RemoveImageOptions>, None)
                        .await
                    {
                        Ok(_) => Ok(true),
                        Err(error) if not_found(&error) => Ok(true),
                        Err(error) if conflict(&error) => Ok(false),
                        Err(error) => Err(error.into()),
                    }
                })?
            };
            if removed {
                fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }

    pub(crate) fn create_volume(&self, state: &Path, id: VolumeId) -> Result<()> {
        let options = VolumeCreateRequest {
            name: Some(volume_name(id)),
            labels: Some(HashMap::from([
                (VOLUME_LABEL.to_owned(), id.to_string()),
                (ROOT_LABEL.to_owned(), state.to_string_lossy().into_owned()),
            ])),
            ..Default::default()
        };
        self.call(move |client| async move {
            client.create_volume(options).await?;
            Ok(())
        })
    }

    pub(crate) fn remove_volume(&self, id: VolumeId) -> Result<bool> {
        let name = volume_name(id);
        self.call(move |client| async move {
            match client
                .remove_volume(&name, None::<RemoveVolumeOptions>)
                .await
            {
                Ok(()) => Ok(true),
                Err(error) if not_found(&error) => Ok(true),
                Err(error) if conflict(&error) => Ok(false),
                Err(error) => Err(error.into()),
            }
        })
    }

    pub(crate) fn volume_exists(&self, id: VolumeId) -> Result<bool> {
        let name = volume_name(id);
        self.call(move |client| async move {
            match client.inspect_volume(&name).await {
                Ok(_) => Ok(true),
                Err(error) if not_found(&error) => Ok(false),
                Err(error) => Err(error.into()),
            }
        })
    }

    pub(crate) fn ping(&self) -> Result<()> {
        self.call(|client| async move {
            client.ping().await?;
            Ok(())
        })
    }
}

fn nvidia_driver() -> Result<String> {
    let version = fs::read_to_string("/proc/driver/nvidia/version")
        .map_err(|error| Error::internal(format!("no NVIDIA driver: {}", error.report())))?;
    driver_version(&version).ok_or_else(|| Error::internal("unreadable NVIDIA driver version"))
}

fn driver_version(text: &str) -> Option<String> {
    let line = text.lines().next()?;
    line.split_whitespace()
        .find(|word| {
            word.split('.').count() >= 2
                && word
                    .split('.')
                    .all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
        })
        .map(str::to_owned)
}

fn forgotten_images(state: &Path) -> PathBuf {
    state.join("docker-images")
}

pub(crate) fn forget_image(state: &Path, id: &str, manifest: &ContentDigest) -> Result<()> {
    let directory = forgotten_images(state);
    host::private_directory(&directory)?;
    Ok(fs::write(directory.join(id), manifest.to_string())?)
}

fn volume_name(id: VolumeId) -> String {
    format!("cell-volume-{id}")
}

pub(crate) struct Container {
    engine: Engine,
    name: String,
    pid: u32,
}

impl Container {
    pub(crate) fn id(&self) -> u32 {
        self.pid
    }

    pub(crate) fn try_wait(&mut self) -> Result<Option<Exit>> {
        let name = self.name.clone();
        let state = self
            .engine
            .call(move |client| async move { inspect(&client, &name).await })?;
        Ok(match state {
            Some(state) if state.running => None,
            Some(state) => Some(Exit::code(state.exit_code)),
            None => Some(Exit::code(None)),
        })
    }

    pub(crate) fn kill(&mut self) -> Result<()> {
        let name = self.name.clone();
        self.engine.call(move |client| async move {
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
                Err(error) => Err(error.into()),
            }
        })
    }

    pub(crate) fn wait(&mut self) -> Result<Exit> {
        host::poll_until(TIMEOUT, POLL, || self.try_wait())?
            .ok_or_else(|| Error::timed_out("container exit timed out"))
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

async fn inspect(client: &Client, name: &str) -> Result<Option<State>> {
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
        Err(error) => Err(error.into()),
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

fn conflict(error: &DockerError) -> bool {
    matches!(
        error,
        DockerError::DockerResponseServerError {
            status_code: 409,
            ..
        }
    )
}

static RUNTIME: LazyLock<std::io::Result<tokio::runtime::Runtime>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("cell-docker")
        .enable_all()
        .build()
});

// Docker calls come from synchronous worker and supervisor threads, some of them
// inside another runtime, so they run on one shared runtime and wait for the result.
fn block_on<T: Send + 'static>(
    future: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let runtime = RUNTIME.as_ref().map_err(|error| {
        Error::internal(format!(
            "docker client runtime is unavailable: {}",
            error.report()
        ))
    })?;
    let (sender, receiver) = mpsc::sync_channel(1);
    runtime.spawn(async move {
        let _ = sender.send(future.await);
    });
    receiver
        .recv()
        .map_err(|_| Error::internal("docker client task stopped"))?
}

mod probe;

#[cfg(test)]
mod tests;
