use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write as _,
    num::NonZeroU16,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{Category, millis};
use capsid_error::{Error, Result};
use capsid_host::Shutdown;
use capsid_model::{
    EgressPolicy, Instance, Launch, Name, RequestId, Resources, Selector,
    access::Whoami,
    api::route,
    cluster::Labels,
    dataset::{Dataset, Mount, Selected, ShareRequest},
    dev::BOX,
    gpu,
    private_network::{
        CreateRequest as NetworkRequest, DnsLabel, Network, NetworkSpec, ServicePort,
    },
    project::{
        CreateRequest as ProjectRequest, Inspection as ProjectInspection, Project,
        RemoveRequest as ProjectRemoval,
    },
    volume::Claim,
    workload::{DeployRequest, Inspection as WorkloadInspection, RemoveRequest, Spec},
};
use capsid_protocol::lifecycle::InitStep;
use clap::Args;
use futures_util::future::try_join_all;
use serde::Serialize;
use tokio::time;

use crate::{
    dev::{
        Found, TAG_ENVIRONMENT, TAG_PERSON, build, person,
        push::{self, GIT_DIRECTORY, VERSION_FILE},
        snapshot, tags,
    },
    instance::{exec, forward},
    output::{Output, Table},
    private_network,
    workload::follow,
};

// The private network of an instance, which its services and box share.
const NETWORK: &str = "dev";

// Where the box sees the snapshot it starts from, to copy into `/work`.
const SNAPSHOT_TARGET: &str = "/mnt/dev-snapshot";

const IDLE: &str = "while :; do sleep 3600; done";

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
        help = "The instance, a project below the current one; dev-PERSON by default"
    )]
    instance: Option<Name>,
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

    #[arg(long, help = "Remove the instance's project, with its volumes")]
    purge: bool,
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

// An instance: a project below the current one.
struct Target {
    name: Name,

    path: String,

    person: String,

    client: Client,
}

async fn target(client: &Client, name: Option<Name>) -> Result<Target> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let parent = whoami.project.ok_or_else(|| {
        Error::precondition_failed("select the project that instances go below, with --project")
    })?;
    let person = person(client).await?;
    let name = match name {
        Some(name) => name,
        None => format!("dev-{person}").parse()?,
    };
    let path = format!("{parent}/{name}");
    let instance = client.clone().in_project(Some(path.clone()));
    Ok(Target {
        name,
        path,
        person,
        client: instance,
    })
}

#[derive(Serialize)]
struct Up {
    instance: String,

    image: String,

    snapshot: u32,

    services: Vec<String>,
}

// Creates the instance's project if it is missing, then its network, its
// services, and the box. Again, it deploys what changed and leaves `/work`.
pub(crate) async fn up(
    client: &Client,
    found: &Found,
    args: UpArgs,
    output: Output,
) -> Result<ExitCode> {
    let lock = found.lock()?;
    let target = target(client, args.name).await?;
    let runtime = found.runtime(args.gpu.is_some());
    let image = build::build(client, found, &lock, runtime, output).await?;
    let version = snapshot::take(client, found, output).await?;
    let sources: Selector = found.sources().parse()?;
    let _: Dataset = client
        .post(
            &route::dataset_share(&sources),
            &ShareRequest { shared: true },
        )
        .await?;
    ensure_project(client, found, &target).await?;

    let provided = provided(found)?;
    let network = if provided.is_empty() {
        None
    } else {
        Some(ensure_network(&target.client, &provided).await?)
    };
    let mut services = Vec::new();
    for name in found.file.services.keys() {
        let mut spec = found.file.service(name)?;
        spec.template.launch.tags = tags(found, &target.person, Some(target.name.as_str()))?;
        if let Some(network) = &network {
            let own: Vec<ServicePort> = provided
                .iter()
                .filter(|port| port.service.as_str() == name.as_str())
                .cloned()
                .collect();
            spec.template.launch.private_network = private_network::attachment(
                &target.client,
                Some(network.clone()),
                own,
                Vec::new(),
                Vec::new(),
                Vec::new(),
            )
            .await?;
        }

        deploy(&target.client, spec, output).await?;
        services.push(name.to_string());
    }

    let mut launch = Launch::new(image.clone());
    let environment = &found.file.environment;
    let root = environment.working_directory.clone();
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
    launch.environment = found.variables(&lock).into_iter().collect();
    launch.working_directory = Some(root.clone());
    launch.egress = EgressPolicy::Public;
    launch.runtime = runtime;
    launch.resources = Resources {
        vcpus: environment.vcpus,
        memory_mib: environment.memory_mib,
        writable_mib: environment.writable_mib,
        gpu: args.gpu,
        ..Resources::default()
    };
    launch.exposed_ports = found
        .file
        .dev
        .forward
        .iter()
        .filter_map(|port| NonZeroU16::new(*port))
        .collect();
    launch.datasets = vec![Mount {
        dataset: found.sources().parse()?,
        version: Selected::Version(version.number),
        target: SNAPSHOT_TARGET.to_owned(),
        writable: false,
        pinned: None,
    }];
    launch.init = vec![InitStep {
        name: "work".to_owned(),
        argv: vec![
            "/bin/sh".to_owned(),
            "-ec".to_owned(),
            first_start(&root, version.number),
        ],
        environment: BTreeMap::new(),
        user: None,
        working_directory: None,
        timeout_ms: Some(millis(SETUP_TIMEOUT)),
    }];
    launch.tags = tags(found, &target.person, Some(target.name.as_str()))?;
    if let Some(network) = &network {
        launch.private_network = private_network::attachment(
            &target.client,
            Some(network.clone()),
            Vec::new(),
            provided.clone(),
            Vec::new(),
            Vec::new(),
        )
        .await?;
    }

    let mut spec = service_spec(BOX, launch)?;
    spec.template.volumes = BTreeMap::from([(
        "work".parse()?,
        Claim {
            size_mib: u64::from(environment.writable_mib),
            path: root,
            uid: 0,
            gid: 0,
            backups: None,
        },
    )]);
    deploy(&target.client, spec, output).await?;
    let up = Up {
        instance: target.path,
        image,
        snapshot: version.number,
        services,
    };
    output.show(&up, |out| writeln!(out, "{}", up.instance))?;
    Ok(ExitCode::SUCCESS)
}

// The box's first start copies the snapshot into `/work`, and records it as
// the first push; a restart finds the version file and leaves `/work` alone.
fn first_start(root: &str, version: u32) -> String {
    let git = format!(
        "git --git-dir={root}/{GIT_DIRECTORY} --work-tree={root} -c user.name=capsid -c user.email=capsid@localhost"
    );
    format!(
        "[ -e {root}/{VERSION_FILE} ] && exit 0\n\
         cp -a {SNAPSHOT_TARGET}/. {root}/\n\
         if command -v git >/dev/null; then\n\
         {git} init -q\n\
         printf '/{GIT_DIRECTORY}\\n/{VERSION_FILE}\\n' > {root}/{GIT_DIRECTORY}/info/exclude\n\
         {git} add -A\n\
         {git} commit -q --allow-empty -m 'snapshot {version}'\n\
         fi\n\
         echo {version} > {root}/{VERSION_FILE}\n"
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

fn service_spec(name: &str, launch: Launch) -> Result<Spec> {
    let mut value = serde_json::to_value(&launch)?;
    let fields = value
        .as_object_mut()
        .ok_or_else(|| Error::internal("a launch is not an object"))?;
    fields.insert("name".to_owned(), name.into());
    fields.insert("kind".to_owned(), "service".into());
    Ok(serde_json::from_value(value)?)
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
    follow::service(client, inspection).await?;
    Ok(())
}

async fn ensure_project(client: &Client, found: &Found, target: &Target) -> Result<()> {
    let existing: Result<ProjectInspection, _> = client
        .get(&route::project(route::project_target(&target.path)))
        .await;
    match existing {
        Ok(_) => Ok(()),
        Err(error) if error.is_not_found() => {
            let labels = Labels::from_pairs([
                (TAG_ENVIRONMENT.to_owned(), found.name().to_owned()),
                (TAG_PERSON.to_owned(), target.person.clone()),
            ])?;
            let request = ProjectRequest {
                request_id: RequestId::new(),
                path: target.path.clone(),
                kind: None,
                profile: None,
                labels,
            };
            let _: Project = client.post(route::PROJECTS, &request).await?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

async fn ensure_network(client: &Client, provided: &[ServicePort]) -> Result<Selector> {
    let selector: Selector = NETWORK.parse()?;
    let spec = NetworkSpec {
        name: NETWORK.parse()?,
        services: provided.to_vec(),
        ordinals: BTreeMap::new(),
    };
    match client.get::<Network>(&route::network(&selector)).await {
        Ok(network) if same_services(&network, provided) => return Ok(selector),
        Ok(_) => {
            return Err(Error::conflict(
                "the instance's network provides other services than the file; run `capsid dev down --purge` and `capsid dev up` again",
            ));
        }
        Err(error) if error.is_not_found() => {}
        Err(error) => return Err(error.into()),
    }

    let request = NetworkRequest {
        request_id: RequestId::new(),
        spec,
    };
    let _: Network = client.post(route::NETWORKS, &request).await?;
    Ok(selector)
}

fn same_services(network: &Network, provided: &[ServicePort]) -> bool {
    let held: BTreeSet<(&str, NonZeroU16)> = network
        .services
        .iter()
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
    held == wanted
}

// Removes the box and the services, keeping the project and its volumes; with
// `--purge`, removes the project.
pub(crate) async fn down(
    client: &Client,
    found: &Found,
    args: DownArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    if args.purge {
        let request = ProjectRemoval {
            request_id: RequestId::new(),
            purge: true,
        };
        let _: Project = client
            .post(
                &route::project_remove(route::project_target(&target.path)),
                &request,
            )
            .await?;
        output.show(&target.path, |out| writeln!(out, "{} removed", target.path))?;
        return Ok(ExitCode::SUCCESS);
    }

    let names = found
        .file
        .services
        .keys()
        .map(ToString::to_string)
        .chain([BOX.to_owned()]);
    for name in names {
        let selector: Selector = name.parse()?;
        let request = RemoveRequest {
            request_id: RequestId::new(),
            volumes: false,
        };
        match target
            .client
            .post::<_, WorkloadInspection>(&route::workload_remove(&selector), &request)
            .await
        {
            Ok(inspection) => {
                follow::removal(&target.client, inspection).await?;
            }
            Err(error) if error.is_not_found() => {}
            Err(error) => return Err(error.into()),
        }
    }

    output.show(&target.path, |out| writeln!(out, "{} stopped", target.path))?;
    Ok(ExitCode::SUCCESS)
}

// The instances below the current project.
pub(crate) async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let whoami: Whoami = client.get(route::WHOAMI).await?;
    let parent = whoami.project.unwrap_or_default();
    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    let instances: Vec<&Project> = projects
        .iter()
        .filter(|project| {
            project.labels.get(TAG_PERSON).is_some()
                && project
                    .path
                    .rsplit_once('/')
                    .is_some_and(|(above, _)| above == parent)
        })
        .collect();
    let mut table = Table::new("NAME\tENVIRONMENT\tPERSON\tCREATED");
    for project in &instances {
        table.row(format_args!(
            "{}\t{}\t{}\t{}",
            project.name,
            project.labels.get(TAG_ENVIRONMENT).unwrap_or("-"),
            project.labels.get(TAG_PERSON).unwrap_or("-"),
            project.created_at
        ));
    }

    output.table(&instances, table)?;
    Ok(ExitCode::SUCCESS)
}

// The box's running instance.
async fn find_box(target: &Target) -> Result<Instance> {
    let selector: Selector = BOX.parse()?;
    let inspection: WorkloadInspection = match target.client.get(&route::workload(&selector)).await
    {
        Ok(inspection) => inspection,
        Err(error) if error.category() == Category::NotFound => {
            return Err(Error::not_found(format!(
                "{} has no box; run `capsid dev up`",
                target.path
            )));
        }
        Err(error) => return Err(error.into()),
    };
    inspection
        .replicas
        .into_iter()
        .find_map(|replica| replica.instance)
        .ok_or_else(|| {
            Error::precondition_failed(format!(
                "the box of {} is not running; run `capsid dev up`",
                target.path
            ))
        })
}

pub(crate) async fn exec(
    client: &Client,
    found: &Found,
    args: ExecArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    push::push(client, &target.client, found, &box_, output).await?;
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

pub(crate) async fn sync(
    client: &Client,
    found: &Found,
    args: SyncArgs,
    output: Output,
) -> Result<ExitCode> {
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    push::push(client, &target.client, found, &box_, output).await?;
    if !args.watch {
        return Ok(ExitCode::SUCCESS);
    }

    let mut shutdown = Shutdown::listen()?;
    let exclude = found.file.sync.exclude.clone();
    let mut pushed = snapshot::fingerprint(&found.root, &exclude)?;
    eprintln!("watching {}; Ctrl-C stops", found.root.display());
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

        match push::push(client, &target.client, found, &box_, output).await {
            Ok(_) => pushed = current,
            Err(error) => eprintln!("push failed: {error}"),
        }
    }
}

pub(crate) async fn pull(
    client: &Client,
    found: &Found,
    args: PullArgs,
    _output: Output,
) -> Result<ExitCode> {
    let relative = args
        .path
        .to_str()
        .filter(|path| {
            !path.is_empty() && !path.starts_with('/') && !path.split('/').any(|part| part == "..")
        })
        .ok_or_else(|| Error::invalid("pull takes a path of the tree, relative to its root"))?
        .trim_end_matches('/')
        .to_owned();
    let target = target(client, args.selected.instance).await?;
    let box_ = find_box(&target).await?;
    let source = format!("{}/{relative}", found.file.environment.working_directory);
    let receipt = target
        .client
        .copy_out(
            &route::instance_files(box_.id),
            RequestId::new(),
            Some(box_.attempt),
            source.into_bytes(),
            &found.root.join(&relative),
        )
        .await?;
    eprintln!(
        "pulled {} entries ({} bytes) into {}",
        receipt.entries,
        receipt.bytes,
        found.root.join(&relative).display()
    );
    Ok(ExitCode::SUCCESS)
}

// The box's changes to the pushed tree as a patch on standard output.
pub(crate) async fn diff(
    client: &Client,
    found: &Found,
    selected: InstanceArgs,
    _output: Output,
) -> Result<ExitCode> {
    let target = target(client, selected.instance).await?;
    let box_ = find_box(&target).await?;
    let root = &found.file.environment.working_directory;
    let git = format!("git --git-dir={root}/{GIT_DIRECTORY} --work-tree={root}");
    let script = format!(
        "command -v git >/dev/null || {{ echo 'the box has no git' >&2; exit 1; }}\ncd {root}\n{git} add -A -N\n{git} diff --binary"
    );
    let argv = vec!["/bin/sh".to_owned(), "-ec".to_owned(), script];
    exec::terminal(&target.client, &box_, argv).await
}

pub(crate) async fn forward(
    client: &Client,
    found: &Found,
    args: ForwardArgs,
    _output: Output,
) -> Result<ExitCode> {
    let ports: Vec<NonZeroU16> = if args.ports.is_empty() {
        found
            .file
            .dev
            .forward
            .iter()
            .filter_map(|port| NonZeroU16::new(*port))
            .collect()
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
        forward::forward(&target.client, &selector, ports)
    }))
    .await?;
    Ok(ExitCode::SUCCESS)
}
