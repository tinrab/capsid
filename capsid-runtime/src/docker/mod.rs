mod probe;

use std::{
    collections::HashMap,
    fmt, fs,
    future::Future,
    io::Write as _,
    os::unix::fs::FileTypeExt,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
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
use capsid_core::{ErrorReport, IgnoreNotFound, files, units::mib};
use capsid_host::{IMAGE_MANIFEST, StateLayout};
use capsid_model::{InstanceId, Isolation, PendingReason, VolumeId};
use capsid_protocol::{
    ContentDigest,
    boot::{BOOT_FILE, CONTAINER_CHANNEL, CONTAINER_DATA, Network, Platform},
    network::HOST_ADDRESS,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_util::io::ReaderStream;

use crate::{DiskSource, Error, Exit, LaunchSpec, Result, boot_config};

const TIMEOUT: Duration = Duration::from_secs(120);
const AGENT: &str = "/.capsid/agent";
const RUN_DIRECTORY: &str = "/run/capsid";
const PIDS_LIMIT: i64 = 4096;
const POLL: Duration = Duration::from_millis(50);
const GPU_KIND: &str = "nvidia.com/gpu";
const MINIMUM_API: (u32, u32) = (1, 44);

// How long closing an engine waits for its runtime's threads.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

// gVisor takes over the interfaces of the namespace it starts in, so the holder
// always runs under runc, whatever the instance's isolation.
const HOLDER_RUNTIME: &str = "runc";

pub const HOLDER_MEMORY_MIB: u64 = 16;

const HOLDER_PIDS_LIMIT: i64 = 4;

pub(crate) const INSTANCE_LABEL: &str = "capsid.instance";

pub(crate) const ROOT_LABEL: &str = "capsid.root";

const VOLUME_LABEL: &str = "capsid.volume";

const HOLDER_LABEL: &str = "capsid.network";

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

pub struct ContainerImage {
    pub manifest: ContentDigest,

    pub archive: PathBuf,
}

pub(crate) fn channel_directory(state: &Path, instance: InstanceId) -> PathBuf {
    state.instance(instance).channel()
}

fn container_name(instance: InstanceId) -> String {
    format!("capsid-{instance}")
}

// The container that holds an instance's network namespace. Docker joins a
// container to another's namespace only at start, so the instance's container
// keeps across attempts while the holder restarts with a fresh namespace for
// each.
fn holder_name(instance: InstanceId) -> String {
    format!("capsid-{instance}-net")
}

#[derive(Clone)]
pub struct Engine {
    client: Client,
    runtime: Arc<ClientRuntime>,
}

impl Engine {
    pub fn connect(socket: &Path) -> Result<Self> {
        let runtime = Arc::new(ClientRuntime::create()?);
        let socket = socket.to_string_lossy().into_owned();
        let client = runtime.block_on(async move {
            Ok(Client::connect_with_unix(
                &socket,
                TIMEOUT.as_secs(),
                API_DEFAULT_VERSION,
            )?)
        })?;
        Ok(Self { client, runtime })
    }

    // Ends the engine's runtime and waits for its threads, so that the caller
    // is single-threaded again, as network creation requires.
    pub fn close(self) -> Result<()> {
        drop(self.client);
        let runtime = Arc::try_unwrap(self.runtime)
            .map_err(|_| Error::internal("docker engine is still shared"))?;
        runtime.close();
        Ok(())
    }

    fn call<T, F>(&self, exchange: impl FnOnce(Client) -> F) -> Result<T>
    where
        T: Send + 'static,
        F: Future<Output = Result<T>> + Send + 'static,
    {
        self.runtime.block_on(exchange(self.client.clone()))
    }

    pub fn prepare(
        &self,
        state: &Path,
        launch: &LaunchSpec<'_>,
        docker: &Docker,
        image: &ContainerImage,
    ) -> Result<()> {
        let channel = reset_channel(state, launch.instance)?;
        capsid_host::atomic_json(
            &channel.join(BOOT_FILE),
            &boot_config(launch, Platform::Container)?,
        )?;
        let reference = image.manifest.to_string();
        let name = container_name(launch.instance);
        let archive = image.archive.clone();
        let manifest = image.manifest.clone();
        let mut body = spec(state, launch, docker, &reference, &channel)?;
        let holder = (launch.network != Network::Isolated).then(|| {
            (
                holder_name(launch.instance),
                holder_spec(state, launch, docker, &reference),
            )
        });
        let require_existing = matches!(launch.disk, DiskSource::Existing | DiskSource::Checkpoint);
        let gpus = usize::from(launch.spec.resources.gpus);
        let available = docker.gpus.clone();
        let owner = format!("{ROOT_LABEL}={}", state.to_string_lossy());
        // Concurrent supervisors must not hand one GPU to two containers, so the
        // lock stays held until the container that names the devices exists.
        let _gpu_lock = if gpus > 0 {
            Some(capsid_host::lock_file(&state.docker_gpus_lock())?)
        } else {
            None
        };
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

        if gpus > 0 {
            assign_gpus(&client, &owner, available, gpus, &mut body).await?;
        }

        if let Some((holder, holder_body)) = holder {
            create_holder(&client, holder, holder_body).await?;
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
            ?;
        Ok(())
    })
    }
}

// Replaces any holder that an interrupted prepare left without the instance's
// container.
async fn create_holder(client: &Client, name: String, body: ContainerCreateBody) -> Result<()> {
    match client
        .remove_container(
            &name,
            Some(RemoveContainerOptions {
                force: true,
                ..Default::default()
            }),
        )
        .await
    {
        Ok(()) => {}
        Err(error) if not_found(&error) => {}
        Err(error) => return Err(error.into()),
    }

    client
        .create_container(
            Some(CreateContainerOptions {
                name: Some(name),
                ..Default::default()
            }),
            body,
        )
        .await?;
    Ok(())
}

pub(crate) fn reset_channel(state: &Path, instance: InstanceId) -> Result<PathBuf> {
    let channel = channel_directory(state, instance);
    files::private_directory(&channel)?;
    for entry in fs::read_dir(&channel)? {
        let entry = entry?;
        if entry.file_type()?.is_socket() || entry.file_name() == BOOT_FILE {
            fs::remove_file(entry.path())?;
        }
    }
    Ok(channel)
}

// The caller holds the GPU lock.
async fn assign_gpus(
    client: &Client,
    owner: &str,
    available: Vec<String>,
    gpus: usize,
    body: &mut ContainerCreateBody,
) -> Result<()> {
    let assigned = assigned_gpus(client, owner).await?;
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
    Ok(())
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
    let memory = i64::try_from(mib(resources.memory_mib.into()))
        .map_err(|_| Error::invalid("memory limit is out of range"))?;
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
            // Sockets, identity files, and up to 16 secret files of 64 KiB, as
            // the guest agent mounts it in a VM.
            tmpfs: Some(HashMap::from([(
                RUN_DIRECTORY.to_owned(),
                "mode=0755,size=2m,nodev,nosuid,noexec".to_owned(),
            )])),
            network_mode: Some(match launch.network {
                Network::Isolated => "none".to_owned(),
                Network::Egress | Network::Private => {
                    format!("container:{}", holder_name(launch.instance))
                }
            }),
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

// The holder's image is the instance's, which is already loaded; it runs only
// the bind-mounted agent, with no capabilities and a read-only root.
fn holder_spec(
    state: &Path,
    launch: &LaunchSpec<'_>,
    docker: &Docker,
    image: &str,
) -> ContainerCreateBody {
    let memory = i64::try_from(mib(HOLDER_MEMORY_MIB)).unwrap_or(i64::MAX);
    ContainerCreateBody {
        image: Some(image.to_owned()),
        entrypoint: Some(vec![AGENT.to_owned()]),
        cmd: Some(vec!["hold".to_owned()]),
        user: Some("0:0".to_owned()),
        working_dir: Some("/".to_owned()),
        env: Some(Vec::new()),
        labels: Some(HashMap::from([
            (HOLDER_LABEL.to_owned(), launch.instance.to_string()),
            (ROOT_LABEL.to_owned(), state.to_string_lossy().into_owned()),
        ])),
        host_config: Some(HostConfig {
            mounts: Some(vec![Mount {
                target: Some(AGENT.to_owned()),
                source: Some(docker.agent.to_string_lossy().into_owned()),
                typ: Some(MountType::BIND),
                read_only: Some(true),
                ..Default::default()
            }]),
            network_mode: Some("none".to_owned()),
            dns: Some(vec![HOST_ADDRESS.to_owned()]),
            memory: Some(memory),
            memory_swap: Some(memory),
            pids_limit: Some(HOLDER_PIDS_LIMIT),
            cap_drop: Some(vec!["ALL".to_owned()]),
            security_opt: Some(vec!["no-new-privileges".to_owned()]),
            readonly_rootfs: Some(true),
            init: Some(false),
            runtime: Some(HOLDER_RUNTIME.to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

impl Engine {
    // Starts the holder with a fresh namespace for this attempt and returns its
    // process ID. A holder that still runs from an earlier attempt is killed
    // first: its namespace lost its interface when that attempt ended.
    pub fn start_holder(&self, instance: InstanceId) -> Result<u32> {
        let name = holder_name(instance);
        kill_container(self, name.clone())?;
        self.call(move |client| async move {
            client.start_container(&name, None).await?;
            match inspect(&client, &name).await? {
                Some(state) if state.running && state.pid != 0 => Ok(state.pid),
                _ => Err(Error::internal("network holder container did not start")),
            }
        })
    }

    pub fn start(&self, instance: InstanceId, networked: bool) -> Result<Container> {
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
            holder: networked.then(|| holder_name(instance)),
            pid,
        })
    }

    pub fn exists(&self, instance: InstanceId) -> Result<bool> {
        let name = container_name(instance);
        self.call(move |client| async move { Ok(inspect(&client, &name).await?.is_some()) })
    }

    pub fn kill(&self, instance: InstanceId) -> Result<()> {
        kill_container(self, container_name(instance))?;
        kill_container(self, holder_name(instance))
    }

    // The holder goes after the instance's container, which joins its namespace.
    pub fn remove(&self, instance: InstanceId) -> Result<()> {
        let names = [container_name(instance), holder_name(instance)];
        self.call(move |client| async move {
            for name in names {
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
                    Ok(()) => {}
                    Err(error) if not_found(&error) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Ok(())
        })
    }

    pub fn gpus(&self) -> Result<Vec<String>> {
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
    pub fn instances(&self, state: &Path) -> Result<Vec<InstanceId>> {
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
    let reference = manifest.to_string();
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
    pub fn gvisor_arguments(&self, runtime: &str, gpu: bool) -> Result<String> {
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

    pub fn describe(&self) -> Result<String> {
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

    pub fn collect_images(&self, state: &Path) -> Result<()> {
        let directory = state.docker_images();
        let Some(entries) = fs::read_dir(&directory).ignore_not_found()? else {
            return Ok(());
        };
        for entry in entries {
            let entry = entry?;
            let prepared = state
                .images()
                .join(entry.file_name())
                .join(IMAGE_MANIFEST)
                .try_exists()?;
            let removed = prepared || {
                let manifest: ContentDigest = fs::read_to_string(entry.path())?.parse()?;
                let reference = manifest.to_string();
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

    pub fn create_volume(&self, state: &Path, id: VolumeId) -> Result<()> {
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

    pub fn remove_volume(&self, id: VolumeId) -> Result<bool> {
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

    pub fn volume_exists(&self, id: VolumeId) -> Result<bool> {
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

pub fn forget_image(state: &Path, id: &ContentDigest, manifest: &ContentDigest) -> Result<()> {
    let directory = state.docker_images();
    files::private_directory(&directory)?;
    let manifest = manifest.to_string();
    Ok(files::atomic_write(&directory.join(id.hex()), |file| {
        file.write_all(manifest.as_bytes())
    })?)
}

// A container that is gone or already stopped needs no kill.
fn kill_container(engine: &Engine, name: String) -> Result<()> {
    engine.call(move |client| async move {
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

fn volume_name(id: VolumeId) -> String {
    format!("capsid-volume-{id}")
}

pub struct Container {
    engine: Engine,
    name: String,
    holder: Option<String>,
    pid: u32,
}

impl Container {
    pub fn id(&self) -> u32 {
        self.pid
    }

    pub fn try_wait(&mut self) -> Result<Option<Exit>> {
        let name = self.name.clone();
        let state = self
            .engine
            .call(move |client| async move { inspect(&client, &name).await })?;
        Ok(match state {
            Some(state) if state.running => None,
            Some(state) => Some(Exit::from_code(state.exit_code)),
            None => Some(Exit::from_code(None)),
        })
    }

    pub fn kill(&mut self) -> Result<()> {
        kill_container(&self.engine, self.name.clone())
    }

    // Once the container has exited, its holder has nothing left to hold.
    pub fn wait(&mut self) -> Result<Exit> {
        let exit = capsid_core::poll_until(TIMEOUT, POLL, || self.try_wait())?
            .ok_or_else(|| Error::timed_out("container exit timed out"))?;
        if let Some(holder) = &self.holder {
            kill_container(&self.engine, holder.clone())?;
        }
        Ok(exit)
    }
}

impl fmt::Debug for Container {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Container")
            .field("name", &self.name)
            .field("holder", &self.holder)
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

// The engine's own runtime. Docker calls come from synchronous worker and
// supervisor threads, some of them inside another runtime, so they run here and
// the caller waits for the result.
struct ClientRuntime(Option<tokio::runtime::Runtime>);

impl ClientRuntime {
    fn create() -> Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("capsid-docker")
            .enable_all()
            .build()?;
        Ok(Self(Some(runtime)))
    }

    fn close(mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_timeout(CLOSE_TIMEOUT);
        }
    }

    fn block_on<T: Send + 'static>(
        &self,
        future: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let runtime = self
            .0
            .as_ref()
            .ok_or_else(|| Error::internal("docker client runtime stopped"))?;
        let (sender, receiver) = mpsc::sync_channel(1);
        runtime.spawn(async move {
            let _ = sender.send(future.await);
        });
        receiver
            .recv()
            .map_err(|_| Error::internal("docker client task stopped"))?
    }
}

impl Drop for ClientRuntime {
    // The last engine may be dropped inside an async task, where a blocking
    // runtime shutdown would panic.
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

#[cfg(test)]
mod tests;
