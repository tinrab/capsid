use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write as _,
    num::NonZeroU16,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{ErrorReport, millis, named_enum};
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{
    DesiredState, EgressPolicy, Instance, Launch, Name, RequestId, Runtime, Selector,
    access::Whoami,
    api::{ALL_PROJECTS, route},
    checkpoint::{
        Checkpoint, CreateRequest as CheckpointRequest, ShareRequest as CheckpointShare,
        State as CheckpointState,
    },
    dataset::{Dataset, Inspection as DatasetInspection, Mount, Pinned, Selected, ShareRequest},
    dev::{BOX, Lock},
    gpu,
    image::ImageInspection,
    private_network::{
        CreateRequest as NetworkRequest, DnsLabel, Import, Network, NetworkSpec, ServicePort,
    },
    project::{
        CreateRequest as ProjectRequest, Inspection as ProjectInspection, Project,
        RemoveRequest as ProjectRemoval,
    },
    volume::Claim,
    workload::{
        DeployRequest, FailoverPolicy, Inspection as WorkloadInspection, Kind, RemoveRequest, Spec,
        Workload,
    },
};
use capsid_protocol::{
    ContentDigest,
    lifecycle::{Command, InitStep},
};
use clap::Args;
use futures_util::future::try_join_all;
use serde::Serialize;
use tokio::time;

use crate::{
    checkpoint,
    cli::{ConfirmArgs, WaitArgs},
    dev::{
        Found, TAG_ENVIRONMENT, build, instance_name, preview,
        push::{self, GIT_DIRECTORY, VERSION_FILE, git, version_mark},
        quote, snapshot, tags, tree_path, workload_spec,
    },
    instance::{create::IDLE, exec, forward},
    output::{Output, Table, or_dash},
    private_network,
    project::{PURGE_TIMEOUT, purged},
    route as routes,
    workload::follow,
};

// The private network of an instance, which its services and box share.
const NETWORK: &str = "dev";

// Where the box sees the snapshot it starts from, to copy into `/work`.
const SNAPSHOT_TARGET: &str = "/mnt/dev-snapshot";

// The workload `capsid dev prebuild` runs, and the start of its checkpoints'
// names, `prebuild-KEY-SNAPSHOT`.
const PREBUILD: &str = "prebuild";

const PREBUILD_KEY_DIGITS: usize = 16;

// How often `dev sync --watch` looks for changes, and how long the tree must
// stay unchanged before a push.
const WATCH_POLL: Duration = Duration::from_millis(500);

const WATCH_SETTLE: Duration = Duration::from_millis(300);

const SETUP_TIMEOUT: Duration = Duration::from_mins(30);

#[derive(Args)]
pub(crate) struct InstanceArgs {
    #[arg(
        long,
        short,
        help = "The instance, a project below the current one, such as dev-ana or dev-ana/fork-2; dev-PERSON by default"
    )]
    pub(crate) instance: Option<String>,
}

#[derive(Args)]
pub(crate) struct PrebuildArgs {
    #[arg(long, help = "Remove the environment's prebuilds instead")]
    rm: bool,
}

#[derive(Args)]
pub(crate) struct ForkArgs {
    #[arg(help = "The copies' names, projects below the instance; fork-1 to fork-N by default")]
    names: Vec<Name>,

    #[arg(long, conflicts_with = "names", help = "How many copies to make")]
    count: Option<NonZeroU16>,

    #[arg(long, help = "The instance to copy; dev-PERSON by default")]
    from: Option<String>,

    #[arg(
        long,
        help = "Keep the checkpoints the copies started from, for later copies"
    )]
    keep: bool,
}

#[derive(Args)]
pub(crate) struct UpArgs {
    #[arg(help = "The instance's name; dev-PERSON by default")]
    name: Option<Name>,

    #[arg(long, help = "GPUs for the box, such as any or h100-80gb:1")]
    gpu: Option<gpu::Request>,
}

#[derive(Args)]
pub(crate) struct DownArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(
        long,
        help = "Remove the instance's project, with its volumes, which needs --yes"
    )]
    purge: bool,

    #[command(flatten)]
    confirm: ConfirmArgs,

    #[command(flatten)]
    wait: WaitArgs,
}

#[derive(Args)]
pub(crate) struct ExecArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(trailing_var_arg = true, required = true)]
    command: Vec<String>,
}

#[derive(Args)]
pub(crate) struct SyncArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(long, help = "Keep pushing each change until Ctrl-C")]
    watch: bool,
}

#[derive(Args)]
pub(crate) struct PullArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "A path of the tree, relative to its root")]
    path: PathBuf,
}

#[derive(Args)]
pub(crate) struct ForwardArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "Ports of the box; those in [dev] forward by default")]
    ports: Vec<NonZeroU16>,
}

#[derive(Args)]
pub(crate) struct OpenArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[arg(help = "A port in [dev] forward; the first one by default")]
    port: Option<NonZeroU16>,

    #[arg(long, help = "Only prints the link, for a browser on another machine")]
    print: bool,
}

// An instance: a project below the current one, `parent`.
struct Target {
    name: Name,

    parent: String,

    path: String,

    client: Client,
}

async fn target(client: &Client, name: Option<String>) -> Result<Target> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let relative = name.unwrap_or_else(|| instance_name(&whoami));
    let parent = whoami.project.ok_or_else(no_project)?;
    // A fork's path goes on below its instance, one name at a time.
    let names = relative
        .split('/')
        .map(|name| Ok(name.parse::<Name>()?))
        .collect::<Result<Vec<_>>>()?;
    let name = names
        .last()
        .cloned()
        .ok_or_else(|| Error::invalid("an instance needs a name"))?;
    let path = format!("{parent}/{relative}");
    let instance = client.clone().in_project(Some(path.clone()));
    Ok(Target {
        name,
        parent,
        path,
        client: instance,
    })
}

// A client of the instance `name`, whose project is created on first use.
pub(crate) async fn enter(client: &Client, found: &Found, name: Option<String>) -> Result<Client> {
    let target = target(client, name).await?;
    ensure_project(client, found, &target).await?;
    Ok(target.client)
}

fn no_project() -> Error {
    Error::precondition_failed("select the project that instances go below, with --project")
}

#[derive(Serialize)]
struct Up {
    instance: String,

    image: String,

    snapshot: u32,

    services: Vec<String>,

    urls: Vec<String>,
}

// Creates the instance's project if it is missing, then its network, its
// services, and the box. Again, it deploys what changed and leaves `/work`.
// The image, the snapshots, and everything else it writes go to the
// instance's project.
pub(crate) async fn up(
    client: &Client,
    found: &Found,
    args: UpArgs,
    output: Output,
) -> Result<ExitCode> {
    let lock = found.lock()?;
    let target = target(client, args.name.map(|name| name.to_string())).await?;
    ensure_project(client, found, &target).await?;
    let runtime = found.runtime(args.gpu.is_some());
    let image = build::build(&target.client, found, &lock, runtime, output).await?;
    let version = snapshot::take(&target.client, found, output).await?;
    let sources = found.sources()?;
    // Forks below mount the instance's snapshots.
    let _: Dataset = target
        .client
        .post(
            &route::dataset_share(&sources),
            &ShareRequest { shared: true },
        )
        .await?;

    let provided = provided(found)?;
    let imports = &found.file.dev.import;
    let network = if provided.is_empty() && imports.is_empty() {
        None
    } else {
        Some(ensure_network(&target.client, &provided, imports).await?)
    };
    let imported = network.as_ref().map_or_default(imported);
    let tagged = tags(found, Some(target.name.as_str()))?;
    let mut services = Vec::new();
    for name in found.file.services.keys() {
        let mut spec = found.file.service(name)?;
        spec.template.launch.tags = tagged.clone();
        if network.is_some() {
            let own: Vec<ServicePort> = provided
                .iter()
                .filter(|port| port.service.as_str() == name.as_str())
                .cloned()
                .collect();
            spec.template.launch.private_network = private_network::attachment(
                &target.client,
                Some(NETWORK.parse()?),
                own,
                imported.clone(),
                Vec::new(),
                Vec::new(),
            )
            .await?;
        }

        if !found.file.stays_awake(name) {
            let_sleep(found, &mut spec, output);
        }

        keep_standby(found, &mut spec, output);

        deploy_awake(&target.client, spec, output).await?;
        services.push(name.to_string());
    }

    // A prebuild of this box starts it from its checkpoint, with the snapshot
    // of the current project that it took, and the push below brings the tree
    // up to date.
    let prebuild = latest_prebuild(
        client,
        &prebuild_key(
            found,
            &lock,
            runtime,
            &image,
            args.gpu.as_ref(),
            &target.parent,
        )?,
    )
    .await?;
    // The prebuild's memory holds the team's image; an instance that built its
    // own under the same name runs that one, which the prebuild can't seed.
    let prebuild = match prebuild {
        Some(found) if same_image(client, &target.client, &image).await? => Some(found),
        Some(_) => {
            output.progress(format_args!(
                "up: the instance built its own {image}, so the box starts without the prebuild"
            ));
            None
        }
        None => None,
    };
    let start = match &prebuild {
        Some((_, at)) => {
            let held: DatasetInspection = client.get(&route::dataset(&sources)).await?;
            Start {
                project: &target.parent,
                version: *at,
                pinned: Some(Pinned {
                    dataset: held.dataset.id,
                    project: held.dataset.project,
                    content: None,
                }),
            }
        }
        None => Start {
            project: &target.path,
            version: version.number,
            pinned: None,
        },
    };
    let mut launch = box_launch(found, &lock, image.clone(), runtime, args.gpu, start)?;
    launch.tags = tagged;
    if network.is_some() {
        let allowed = provided.iter().chain(&imported).cloned().collect();
        launch.private_network = private_network::attachment(
            &target.client,
            Some(NETWORK.parse()?),
            Vec::new(),
            allowed,
            Vec::new(),
            Vec::new(),
        )
        .await?;
    }

    let mut spec = box_spec(BOX, found, launch)?;
    spec.template.seed = prebuild.as_ref().map(|(record, _)| record.id.to_string());
    let_sleep(found, &mut spec, output);
    keep_standby(found, &mut spec, output);
    deploy_awake(&target.client, spec, output).await?;
    if prebuild.is_some() {
        push_to_box(&target, found, output).await?;
    }

    let urls = preview::put(&target.client, &found.file.dev.forward, output).await?;
    let up = Up {
        instance: target.path,
        image,
        snapshot: version.number,
        services,
        urls,
    };
    output.show(&up, |out| {
        writeln!(out, "{}", up.instance)?;
        up.urls.iter().try_for_each(|url| writeln!(out, "{url}"))
    })?;
    Ok(ExitCode::SUCCESS)
}

// Whether `image` names the same build for the instance as for the current
// project.
async fn same_image(client: &Client, instance: &Client, image: &str) -> Result<bool> {
    let path = route::image(image);
    let ours: ImageInspection = client.get(&path).await?;
    let theirs: ImageInspection = instance.get(&path).await?;
    Ok(ours.entry.preparation.id == theirs.entry.preparation.id)
}

// The ports of the services that `network` imports.
fn imported(network: &Network) -> Vec<ServicePort> {
    network
        .services
        .iter()
        .filter(|service| service.source.is_some())
        .flat_map(|service| {
            service.ports.iter().map(|port| ServicePort {
                service: service.name.clone(),
                port: *port,
            })
        })
        .collect()
}

// The snapshot a box starts from: a version of the sources dataset of the
// project at `project`, which is pinned when the box is in another project.
struct Start<'a> {
    project: &'a str,

    version: u32,

    pinned: Option<Pinned>,
}

// The box's launch from the environment, before the instance's tags and
// network.
fn box_launch(
    found: &Found,
    lock: &Lock,
    image: String,
    runtime: Runtime,
    gpu: Option<gpu::Request>,
    start: Start<'_>,
) -> Result<Launch> {
    let root = found.file.environment.working_directory.clone();
    let mut launch = found.launch(image, lock, runtime, gpu);
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
    launch.egress = EgressPolicy::Public;
    launch.exposed_ports.clone_from(&found.file.dev.forward);
    launch.datasets = vec![Mount {
        dataset: found.sources()?.as_str().parse()?,
        version: Selected::Version(start.version),
        target: SNAPSHOT_TARGET.to_owned(),
        writable: false,
        pinned: start.pinned,
    }];
    launch.init = vec![InitStep {
        name: "work".to_owned(),
        command: Command::new(vec![
            "/bin/sh".to_owned(),
            "-ec".to_owned(),
            first_start(
                &root,
                start.project,
                start.version,
                &found.file.dev.prebuild,
            ),
        ]),
        timeout_ms: Some(millis(SETUP_TIMEOUT)),
    }];
    Ok(launch)
}

// A box workload: the launch with a volume for the working directory.
fn box_spec(name: &str, found: &Found, launch: Launch) -> Result<Spec> {
    let environment = &found.file.environment;
    let mut spec = workload_spec(name, Kind::Service, None, launch);
    spec.template.volumes = BTreeMap::from([(
        "work".parse()?,
        Claim {
            size_mib: u64::from(environment.writable_mib),
            path: environment.working_directory.clone(),
            uid: 0,
            gid: 0,
            backups: None,
        },
    )]);
    Ok(spec)
}

// The key of a box's prebuilds in the project at `project`: a digest of its
// launch from this image, with the prebuild commands, whatever snapshot it
// starts from.
fn prebuild_key(
    found: &Found,
    lock: &Lock,
    runtime: Runtime,
    image: &str,
    gpu: Option<&gpu::Request>,
    project: &str,
) -> Result<String> {
    let launch = box_launch(
        found,
        lock,
        image.to_owned(),
        runtime,
        gpu.cloned(),
        Start {
            project,
            version: 0,
            pinned: None,
        },
    )?;
    let digest = ContentDigest::of(&serde_json::to_vec(&launch)?);
    Ok(digest.hex().chars().take(PREBUILD_KEY_DIGITS).collect())
}

// The prebuilds of the current project with `key`, each with the snapshot it
// started from.
async fn prebuilds(client: &Client, key: &str) -> Result<Vec<(Checkpoint, u32)>> {
    let prefix = format!("{PREBUILD}-{key}-");
    let records: Vec<Checkpoint> = client.list(route::CHECKPOINTS).await?;
    Ok(records
        .into_iter()
        .filter(|record| {
            !matches!(
                record.state,
                CheckpointState::Deleting | CheckpointState::Deleted
            )
        })
        .filter_map(|record| {
            let version = record
                .name
                .as_deref()?
                .strip_prefix(&prefix)?
                .parse()
                .ok()?;
            Some((record, version))
        })
        .collect())
}

// The newest ready prebuild with `key`, which a new box starts from.
async fn latest_prebuild(client: &Client, key: &str) -> Result<Option<(Checkpoint, u32)>> {
    Ok(prebuilds(client, key)
        .await?
        .into_iter()
        .filter(|(record, _)| record.shared && matches!(record.state, CheckpointState::Ready))
        .max_by_key(|(_, version)| *version))
}

#[derive(Serialize)]
struct Removed {
    removed: Vec<String>,
}

#[derive(Serialize)]
struct Prebuilt {
    checkpoint: String,

    snapshot: u32,
}

// Starts a box of the environment in the current project, without services,
// waits for its first start and the prebuild commands, and saves it for the
// boxes of instances below to start from; then removes the box.
pub(crate) async fn prebuild(
    client: &Client,
    found: &Found,
    args: PrebuildArgs,
    output: Output,
) -> Result<ExitCode> {
    let lock = found.lock()?;
    let runtime = found.runtime(false);
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let project = whoami.project.ok_or_else(no_project)?;
    let image = build::build(client, found, &lock, runtime, output).await?;
    let key = prebuild_key(found, &lock, runtime, &image, None, &project)?;
    let older = prebuilds(client, &key).await?;
    if args.rm {
        for (record, _) in &older {
            checkpoint::discard(client, record.id, RequestId::new()).await?;
        }

        let removed = Removed {
            removed: older
                .into_iter()
                .filter_map(|(record, _)| record.name)
                .collect(),
        };
        output.show(&removed, |out| {
            writeln!(out, "{} prebuilds removed", removed.removed.len())
        })?;
        return Ok(ExitCode::SUCCESS);
    }

    let version = snapshot::take(client, found, output).await?;
    let name = format!("{PREBUILD}-{key}-{}", version.number);
    if let Some((record, _)) = older
        .iter()
        .find(|(record, _)| record.name.as_deref() == Some(name.as_str()))
    {
        let prebuilt = Prebuilt {
            checkpoint: name,
            snapshot: version.number,
        };
        output.show(&prebuilt, |out| {
            writeln!(out, "{} is up to date", record.id)
        })?;
        return Ok(ExitCode::SUCCESS);
    }

    let sources = found.sources()?;
    let _: Dataset = client
        .post(
            &route::dataset_share(&sources),
            &ShareRequest { shared: true },
        )
        .await?;
    let start = Start {
        project: &project,
        version: version.number,
        pinned: None,
    };
    let launch = box_launch(found, &lock, image, runtime, None, start)?;
    deploy(client, box_spec(PREBUILD, found, launch)?, output).await?;
    let selector: Selector = PREBUILD.parse()?;
    let inspection: WorkloadInspection = client.get(&route::workload(&selector)).await?;
    let instance = inspection
        .replicas
        .iter()
        .find_map(|replica| replica.instance.as_ref())
        .ok_or_else(|| Error::internal("the prebuild box is not running"))?;
    output.progress(format_args!("prebuild: checkpointing the box"));
    capture_shared(client, instance, Some(name.clone())).await?;

    let removal = RemoveRequest {
        request_id: RequestId::new(),
        volumes: true,
    };
    let inspection: WorkloadInspection = client
        .post(&route::workload_remove(&selector), &removal)
        .await?;
    follow::removal(client, inspection, follow::TIMEOUT).await?;
    for (record, _) in &older {
        checkpoint::discard(client, record.id, RequestId::new()).await?;
    }

    let prebuilt = Prebuilt {
        checkpoint: name,
        snapshot: version.number,
    };
    output.show(&prebuilt, |out| writeln!(out, "{}", prebuilt.checkpoint))?;
    Ok(ExitCode::SUCCESS)
}

// The box's first start copies the snapshot into `/work`, runs the prebuild
// commands there, and records it as the first push; a restart finds the
// version file and leaves `/work` alone.
fn first_start(root: &str, project: &str, version: u32, prebuild: &[String]) -> String {
    let git = git(root);
    let mark = quote(&version_mark(project, version));
    let message = quote(&format!("snapshot {version} of {project}"));
    let tree = quote(root);
    let git_directory = quote(&format!("{root}/{GIT_DIRECTORY}"));
    let version_file = quote(&format!("{root}/{VERSION_FILE}"));
    let snapshot = quote(&format!("{SNAPSHOT_TARGET}/."));
    let commands = prebuild.join("\n");
    format!(
        "[ -e {version_file} ] && exit 0\n\
         cp -a {snapshot} {tree}/\n\
         cd {tree}\n\
         if command -v git >/dev/null; then\n\
         {git} init -q\n\
         printf '/{GIT_DIRECTORY}\\n/{VERSION_FILE}*\\n' > {git_directory}/info/exclude\n\
         {git} add -A -f -- . ':(exclude){GIT_DIRECTORY}'\n\
         {git} commit -q --allow-empty -m {message}\n\
         fi\n\
         {commands}\n\
         echo {mark} > {version_file}\n"
    )
}

// The ports the file's services provide on the instance's network.
fn provided(found: &Found) -> Result<Vec<ServicePort>> {
    let mut ports = Vec::new();
    for name in found.file.services.keys() {
        let spec = found.file.service(name)?;
        let service: DnsLabel = name.as_str().parse()?;
        for port in &spec.template.launch.exposed_ports {
            ports.push(ServicePort {
                service: service.clone(),
                port: *port,
            });
        }
    }
    Ok(ports)
}

async fn deploy(client: &Client, spec: Spec, output: Output) -> Result<()> {
    let name = spec.template.name.clone();
    output.progress(format_args!("up: deploying {name}"));
    let request = DeployRequest {
        request_id: RequestId::new(),
        spec,
        expect: None,
    };
    let inspection: WorkloadInspection = client.post(route::WORKLOADS, &request).await?;
    follow::service(client, inspection, follow::TIMEOUT).await?;
    Ok(())
}

// Sets the file's idle time, or says why the sandbox stays awake.
fn let_sleep(found: &Found, spec: &mut Spec, output: Output) {
    let name = spec.template.name.clone();
    if let Err(reason) = found.file.dev.let_sleep(spec) {
        output.progress(format_args!("up: {name} stays awake when idle: {reason}"));
    }
}

// Gives it the file's standby, or says why it has none.
fn keep_standby(found: &Found, spec: &mut Spec, output: Output) {
    let name = spec.template.name.clone();
    if let Err(reason) = found.file.dev.keep_standby(spec) {
        output.progress(format_args!("up: {name} has no standby: {reason}"));
    }
}

// Deploys `spec`, and wakes its replica if it sleeps with nothing to change.
async fn deploy_awake(client: &Client, spec: Spec, output: Output) -> Result<()> {
    let name: Selector = spec.template.name.parse()?;
    deploy(client, spec, output).await?;
    awake_replica(client, &name).await?;
    Ok(())
}

// The replica of a workload, which wakes first if it sleeps; None for one
// without a replica.
async fn awake_replica(client: &Client, name: &Selector) -> Result<Option<Instance>> {
    let inspection: WorkloadInspection = client.get(&route::workload(name)).await?;
    let found = inspection
        .replicas
        .into_iter()
        .find_map(|replica| replica.instance);
    let Some(instance) = found else {
        return Ok(None);
    };
    let id: Selector = instance.id.to_string().parse()?;
    Ok(Some(client.post_empty(&route::instance_wake(&id)).await?))
}

async fn ensure_project(client: &Client, found: &Found, target: &Target) -> Result<()> {
    let path = route::project(route::project_target(&target.path));
    if client.find::<ProjectInspection>(&path).await?.is_none() {
        let request = ProjectRequest {
            request_id: RequestId::new(),
            path: target.path.clone(),
            kind: None,
            profile: None,
            labels: tags(found, None)?,
        };
        let _: Project = client.post(route::PROJECTS, &request).await?;
    }
    Ok(())
}

// The instance's network, with the services the file provides and those it
// imports.
async fn ensure_network(
    client: &Client,
    provided: &[ServicePort],
    imports: &[Import],
) -> Result<Network> {
    if let Some(network) = find_network(client).await? {
        if same_services(&network, provided, imports) {
            return Ok(network);
        }
        return Err(Error::conflict(
            "the instance's network has other services than the file; run `capsid dev down --purge --yes` and `capsid dev up` again",
        ));
    }

    let request = NetworkRequest {
        request_id: RequestId::new(),
        spec: NetworkSpec {
            name: NETWORK.parse()?,
            services: provided.to_vec(),
            ordinals: BTreeMap::new(),
            holders: Default::default(),
            addresses: BTreeMap::new(),
            imports: imports.to_vec(),
        },
    };
    Ok(client.post(route::NETWORKS, &request).await?)
}

fn same_services(network: &Network, provided: &[ServicePort], imports: &[Import]) -> bool {
    let held: BTreeSet<(&str, NonZeroU16)> = network
        .services
        .iter()
        .filter(|service| service.source.is_none())
        .flat_map(|service| {
            service
                .ports
                .iter()
                .map(|port| (service.name.as_str(), *port))
        })
        .collect();
    let wanted: BTreeSet<(&str, NonZeroU16)> = provided
        .iter()
        .map(|port| (port.service.as_str(), port.port))
        .collect();
    let held_imports: BTreeSet<&Import> = network
        .services
        .iter()
        .filter_map(|service| service.source.as_ref().map(|source| &source.import))
        .collect();
    held == wanted && held_imports == imports.iter().collect()
}

#[derive(Serialize)]
struct Down {
    instance: String,

    purged: bool,
}

// Removes the box and the services, those that the file no longer names too,
// keeping the project and its volumes; with `--purge`, removes the project.
pub(crate) async fn down(client: &Client, args: DownArgs, output: Output) -> Result<ExitCode> {
    if args.purge {
        args.confirm
            .require("the instance's project and everything in it")?;
    }

    let target = target(client, args.selected.instance).await?;
    if args.purge {
        purge(client, &target, args.wait.or(PURGE_TIMEOUT), output).await?;
    } else {
        remove_workloads(&target, args.wait.or(follow::TIMEOUT)).await?;
    }

    let down = Down {
        instance: target.path,
        purged: args.purge,
    };
    output.show(&down, |out| {
        let state = if down.purged { "removed" } else { "stopped" };
        writeln!(out, "{} {state}", down.instance)
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn purge(
    client: &Client,
    target: &Target,
    wait: Option<Duration>,
    output: Output,
) -> Result<()> {
    let request = ProjectRemoval {
        request_id: RequestId::new(),
        purge: true,
    };
    let path = route::project_remove(route::project_target(&target.path));
    let project: Project = client.post(&path, &request).await?;
    if let Some(timeout) = wait {
        purged(client, &project, timeout, output).await?;
    }
    Ok(())
}

async fn remove_workloads(target: &Target, wait: Option<Duration>) -> Result<()> {
    preview::remove_except(&target.client, &[]).await?;
    let workloads: Vec<Workload> = target.client.list(route::WORKLOADS).await?;
    for workload in workloads {
        let request = RemoveRequest {
            request_id: RequestId::new(),
            volumes: false,
        };
        let inspection: WorkloadInspection = target
            .client
            .post(&route::workload_remove(workload.id), &request)
            .await?;
        if let Some(timeout) = wait {
            follow::removal(&target.client, inspection, timeout).await?;
        }
    }
    Ok(())
}

#[derive(Serialize)]
struct Forked {
    instance: String,

    copies: Vec<String>,
}

// Copies a running instance into projects below it. Each workload's replica
// is checkpointed without stopping and shared with the projects below; each
// copy gets a network like the instance's, at the same addresses, and the
// workloads seeded from the checkpoints. Services first, then the box, one
// after the other, so a service's data is as of its own checkpoint.
pub(crate) async fn fork(
    client: &Client,
    found: &Found,
    args: ForkArgs,
    output: Output,
) -> Result<ExitCode> {
    let source = target(client, args.from).await?;
    let names: Vec<Name> = match args.count {
        Some(count) => (1..=count.get())
            .map(|number| Ok(format!("fork-{number}").parse()?))
            .collect::<Result<_>>()?,
        None if args.names.is_empty() => vec!["fork-1".parse()?],
        None => args.names,
    };

    let workloads = found
        .file
        .services
        .keys()
        .map(ToString::to_string)
        .chain([BOX.to_owned()]);
    let mut seeds = Vec::new();
    for name in workloads {
        let selector: Selector = name.parse()?;
        let inspection: WorkloadInspection = source.client.get(&route::workload(&selector)).await?;
        let instance = awake_replica(&source.client, &selector)
            .await?
            .ok_or_else(|| {
                Error::precondition_failed(format!(
                    "{name} of {} is not running; run `capsid dev up`",
                    source.path
                ))
            })?;
        output.progress(format_args!("fork: checkpointing {name}"));
        let record = capture_shared(&source.client, &instance, None).await?;
        seeds.push((inspection, record));
    }

    let network = find_network(&source.client).await?;
    let mut copies = Vec::new();
    for name in names {
        let path = format!("{}/{name}", source.path);
        let copy = Target {
            client: client.clone().in_project(Some(path.clone())),
            name,
            parent: source.parent.clone(),
            path,
        };
        ensure_project(client, found, &copy).await?;
        let network = match &network {
            Some(network) => Some(like_network(&copy.client, network).await?),
            None => None,
        };
        let tagged = tags(found, Some(copy.name.as_str()))?;
        for (inspection, record) in &seeds {
            let mut template = inspection.revision.spec.clone();
            template.seed = Some(record.id.to_string());
            template.launch.tags = tagged.clone();
            if let (Some(attachment), Some(network)) =
                (&mut template.launch.private_network, &network)
            {
                attachment.network = network.id;
            }

            let spec = Spec {
                failover: FailoverPolicy::default(),
                autoscale: None,
                disruption: Default::default(),
                replicas: inspection.workload.desired_replicas,
                template,
            };
            deploy(&copy.client, spec, output).await?;
        }

        preview::put(&copy.client, &found.file.dev.forward, output).await?;
        copies.push(copy.path);
    }

    // A seed starts only a replica's first attempt, so the copies no longer
    // need the checkpoints.
    if !args.keep {
        for (_, record) in &seeds {
            checkpoint::discard(&source.client, record.id, RequestId::new()).await?;
        }
    }

    let forked = Forked {
        instance: source.path,
        copies,
    };
    output.show(&forked, |out| {
        forked
            .copies
            .iter()
            .try_for_each(|copy| writeln!(out, "{copy}"))
    })?;
    Ok(ExitCode::SUCCESS)
}

// Checkpoints `instance` without stopping it, and shares the checkpoint with
// the projects below.
async fn capture_shared(
    client: &Client,
    instance: &Instance,
    name: Option<String>,
) -> Result<Checkpoint> {
    let request = CheckpointRequest {
        request_id: RequestId::new(),
        instance: instance.id.to_string(),
        name,
        keep_running: true,
    };
    let record = checkpoint::capture(client, &request).await?;
    Ok(client
        .post(
            &route::checkpoint_share(record.id),
            &CheckpointShare { shared: true },
        )
        .await?)
}

// The instance's network, if it has one.
async fn find_network(client: &Client) -> Result<Option<Network>> {
    let selector: Selector = NETWORK.parse()?;
    Ok(client.find(&route::network(&selector)).await?)
}

// The copy's network, with the services of `source` at the same addresses.
async fn like_network(client: &Client, source: &Network) -> Result<Network> {
    if let Some(network) = find_network(client).await? {
        return Ok(network);
    }

    let request = NetworkRequest {
        request_id: RequestId::new(),
        spec: NetworkSpec::like(NETWORK.parse()?, source),
    };
    Ok(client.post(route::NETWORKS, &request).await?)
}

named_enum! {
    // What an instance's box and services do, taken together.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
    enum Activity {
        Running = "running",
        Sleeping = "sleeping",
        Stopped = "stopped",
    }
}

impl Activity {
    // An instance runs while anything in it does, and sleeps once the last of
    // it has fallen asleep.
    fn of<'a>(sandboxes: impl Iterator<Item = &'a Instance>) -> Self {
        let mut activity = Self::Stopped;
        for sandbox in sandboxes {
            if sandbox.desired == DesiredState::Running {
                return Self::Running;
            }

            if sandbox.asleep() {
                activity = Self::Sleeping;
            }
        }
        activity
    }
}

#[derive(Serialize)]
struct Listed<'a> {
    #[serde(flatten)]
    project: &'a Project,

    state: Activity,
}

// The instances below the current project.
pub(crate) async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let parent = whoami.project.ok_or_else(no_project)?;
    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    // Forks are listed by their path below the current project, under their
    // instance.
    let above = format!("{parent}/");
    let every = client.clone().in_project(Some(ALL_PROJECTS.to_owned()));
    let sandboxes: Vec<Instance> = every.list(route::INSTANCES).await?;
    let instances: Vec<Listed<'_>> = projects
        .iter()
        .filter(|project| {
            project.labels.get(TAG_ENVIRONMENT).is_some() && project.path.starts_with(&above)
        })
        .map(|project| Listed {
            project,
            state: Activity::of(
                sandboxes
                    .iter()
                    .filter(|sandbox| sandbox.project == project.id),
            ),
        })
        .collect();
    let mut table = Table::new("NAME\tSTATE\tENVIRONMENT\tCREATOR\tCREATED");
    for Listed { project, state } in &instances {
        table.row(format_args!(
            "{}\t{state}\t{}\t{}\t{}",
            project.path.strip_prefix(&above).unwrap_or(&project.path),
            or_dash(project.labels.get(TAG_ENVIRONMENT)),
            or_dash(project.created_by.as_ref()),
            project.created_at
        ));
    }

    output.table(&instances, table)?;
    Ok(ExitCode::SUCCESS)
}

// The box's instance, awake.
async fn find_box(target: &Target) -> Result<Instance> {
    match awake_replica(&target.client, &BOX.parse()?).await {
        Ok(Some(instance)) => Ok(instance),
        Ok(None) => Err(Error::precondition_failed(format!(
            "the box of {} is not running; run `capsid dev up`",
            target.path
        ))),
        Err(error) if error.is_not_found() => Err(Error::not_found(format!(
            "{} has no box; run `capsid dev up`",
            target.path
        ))),
        Err(error) => Err(error),
    }
}

pub(crate) async fn exec(
    client: &Client,
    found: &Found,
    args: ExecArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    push::push(&target.client, &target.path, found, &box_, output).await?;
    exec::terminal(&target.client, &box_, args.command).await
}

pub(crate) async fn shell(
    client: &Client,
    found: &Found,
    selected: InstanceArgs,
    output: Output,
) -> Result<ExitCode> {
    let argv = [
        "/bin/sh",
        "-c",
        "if command -v bash >/dev/null; then exec bash -l; fi; exec sh -l",
    ]
    .map(str::to_owned)
    .to_vec();
    exec(
        client,
        found,
        ExecArgs {
            selected,
            command: argv,
        },
        output,
    )
    .await
}

// Finds the box again for each push, since a sleep and a new revision each
// give it a new attempt.
async fn push_to_box(target: &Target, found: &Found, output: Output) -> Result<()> {
    let box_ = find_box(target).await?;
    push::push(&target.client, &target.path, found, &box_, output).await?;
    Ok(())
}

pub(crate) async fn sync(
    client: &Client,
    found: &Found,
    args: SyncArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    if !args.watch {
        push_to_box(&target, found, output).await?;
        return Ok(ExitCode::SUCCESS);
    }

    let exclude = found.file.sync.exclude.clone();
    // Before the push, so that an edit made during it is pushed next.
    let mut pushed = snapshot::fingerprint(&found.root, &exclude)?;
    push_to_box(&target, found, output).await?;
    let mut shutdown = Shutdown::listen()?;
    output.progress(format_args!(
        "watching {}; Ctrl-C stops",
        found.root.display()
    ));
    loop {
        tokio::select! {
            () = shutdown.requested() => return Ok(ExitCode::SUCCESS),
            () = time::sleep(WATCH_POLL) => {}
        }

        let mut current = snapshot::fingerprint(&found.root, &exclude)?;
        if current == pushed {
            continue;
        }

        // Wait for the editor to finish writing.
        loop {
            time::sleep(WATCH_SETTLE).await;
            let settled = snapshot::fingerprint(&found.root, &exclude)?;
            if settled == current {
                break;
            }

            current = settled;
        }

        match push_to_box(&target, found, output).await {
            Ok(()) => pushed = current,
            Err(error) => eprintln!("push failed: {}", error.report()),
        }
    }
}

pub(crate) async fn pull(
    client: &Client,
    found: &Found,
    args: PullArgs,
    output: Output,
) -> Result<ExitCode> {
    let relative = args
        .path
        .to_str()
        .ok_or_else(|| Error::invalid("the path to pull is not UTF-8"))?
        .trim_end_matches('/')
        .to_owned();
    tree_path(&relative, "the path to pull")?;
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    let source = format!("{}/{relative}", found.file.environment.working_directory);
    let destination = found.root.join(&relative);
    let receipt = target
        .client
        .copy_out(
            &route::instance_files(box_.id),
            RequestId::new(),
            Some(box_.attempt),
            source.into_bytes(),
            &destination,
        )
        .await?;
    output.show(&receipt, |out| {
        writeln!(
            out,
            "pulled {} entries ({} bytes) into {}",
            receipt.entries,
            receipt.bytes,
            destination.display()
        )
    })?;
    Ok(ExitCode::SUCCESS)
}

// The box's changes to the pushed tree as a patch on standard output.
pub(crate) async fn diff(
    client: &Client,
    found: &Found,
    selected: InstanceArgs,
) -> Result<ExitCode> {
    let target = target(client, selected.instance).await?;
    let box_ = find_box(&target).await?;
    let root = &found.file.environment.working_directory;
    let git = git(root);
    let script = format!(
        "command -v git >/dev/null || {{ echo 'the box has no git' >&2; exit 1; }}\ncd {}\n{git} add -A -N\n{git} diff --binary",
        quote(root)
    );
    let argv = vec!["/bin/sh".to_owned(), "-ec".to_owned(), script];
    exec::terminal(&target.client, &box_, argv).await
}

pub(crate) async fn forward(
    client: &Client,
    found: &Found,
    args: ForwardArgs,
    output: Output,
) -> Result<ExitCode> {
    let ports = if args.ports.is_empty() {
        found.file.dev.forward.clone()
    } else {
        args.ports
    };
    if ports.is_empty() {
        return Err(Error::invalid(
            "name the ports to forward, or list them in [dev] forward",
        ));
    }

    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    let selector: Selector = box_.id.to_string().parse()?;
    try_join_all(ports.into_iter().map(|port| {
        let ports = forward::Ports {
            local: port.get(),
            guest: port,
        };
        forward::forward(&target.client, &selector, ports, output)
    }))
    .await?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn open(
    client: &Client,
    found: &Found,
    args: OpenArgs,
    output: Output,
) -> Result<ExitCode> {
    let port = args
        .port
        .or_else(|| found.file.dev.forward.first().copied())
        .ok_or_else(|| Error::invalid("list the ports to open in [dev] forward"))?;
    let target = target(client, args.selected.instance).await?;
    let url = preview::url(&target.client, port).await?;
    routes::open_url(url, args.print, client, output).await
}

#[cfg(test)]
mod tests {
    use std::{fs, process::Command};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_the_first_start_commits_all_of_the_snapshot_and_nothing_else() -> Result {
        let directory = tempfile::tempdir()?;
        let (snapshot, tree) = (directory.path().join("s"), directory.path().join("w"));
        fs::create_dir(&snapshot)?;
        fs::create_dir(&tree)?;
        fs::write(snapshot.join(".gitignore"), "*.log\n")?;
        fs::write(snapshot.join("kept.log"), "kept")?;
        let root = tree.to_str().ok_or("the path is not UTF-8")?;
        let prebuild = ["echo built > built.txt".to_owned()];
        let script = first_start(root, "acme/dev", 3, &prebuild)
            .replace(SNAPSHOT_TARGET, snapshot.to_str().ok_or("not UTF-8")?);
        for _ in 0..2 {
            let output = Command::new("/bin/sh").args(["-ec", &script]).output()?;
            assert!(output.status.success(), "{output:?}");
        }

        let output = Command::new("/bin/sh")
            .args(["-ec", &format!("{} ls-files", git(root))])
            .output()?;
        assert_eq!(String::from_utf8(output.stdout)?, ".gitignore\nkept.log\n");
        assert_eq!(fs::read_to_string(tree.join(VERSION_FILE))?, "acme/dev:3\n");
        assert!(tree.join("built.txt").is_file());
        Ok(())
    }
}
