use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    num::NonZeroU16,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_artifact::image::PreparedImage;
use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, InstanceId, InstanceSpec, Launch, Name, ObservedState, PublishedPort,
    PullPolicy, RequestId, Resources, RunSpec, Runtime, Selector, VolumeMount, VolumeMountRequest,
    WorkspaceMount, WorkspaceMountRequest,
    api::{CreateRequest, Creation, RunRequest, route},
    bundle,
    cluster::Labels,
    dataset, event, gpu,
    ledger::Binding,
    placement::{Priority, Rules},
    private_network::{Attachment, Caller, HttpRule, ServicePort},
    project::parse_mib,
    restart::Policy,
    run::{self, RunResponse, RunStage},
    validate_secrets, volume, workspace,
};
use capsid_protocol::{
    ContentDigest, Probe, Signal,
    identity::{Delivery, TokenFile},
    lifecycle::InitStep,
    secrets,
};
use clap::Args;

use crate::{
    cli::{PlacementArgs, RequestArgs, parse},
    egress,
    instance::{
        logs::{self, Follow},
        wait_operation,
    },
    output::Output,
    private_network, secret, wait,
};

const RUN_TIMEOUT: Duration = Duration::from_secs(420);

const REMOVAL_TIMEOUT: Duration = Duration::from_secs(45);

#[derive(Args)]
pub(crate) struct RunArgs {
    #[arg(long)]
    pub(crate) name: Option<Name>,

    #[arg(
        long,
        conflicts_with_all = ["prepared", "node", "detach"],
        help = "Run the image on this machine in the host runtime, through a daemon of its own that stops when the run ends. Nothing isolates the process: it shares this machine's network and runs as this user"
    )]
    pub(crate) local: bool,

    #[arg(
        long,
        requires = "local",
        help = "An OCI layout directory that --local imports as IMAGE first"
    )]
    pub(crate) layout: Option<PathBuf>,

    #[arg(
        long,
        requires = "local",
        conflicts_with = "auto_remove",
        help = "Keep a --local instance, stopped, after the run"
    )]
    pub(crate) keep: bool,

    #[arg(
        long,
        env = "CAPSID_GUEST_ASSETS",
        help = "The guest asset bundle whose agent a --local run starts"
    )]
    pub(crate) guest_assets: Option<PathBuf>,

    #[arg(long, required_unless_present = "image", conflicts_with = "image")]
    prepared: Option<PathBuf>,

    #[arg(required_unless_present = "prepared", conflicts_with = "prepared")]
    pub(crate) image: Option<String>,

    #[arg(long = "pull", default_value = "missing", conflicts_with = "prepared")]
    pull_policy: PullPolicy,

    #[arg(long)]
    entrypoint: Option<String>,

    #[arg(short = 'e', long = "env")]
    environment: Vec<String>,

    #[arg(long = "secret-env", help = "ENV=SECRET or ENV=SECRET@REVISION")]
    secret_environment: Vec<String>,

    #[arg(
        long = "secret-file",
        help = "FILE=SECRET[@REVISION] under /run/capsid/secrets, with :SIGNAL to signal the process when it changes"
    )]
    secret_files: Vec<String>,

    #[arg(
        long = "credential",
        help = "NAME=ISSUER: a database user the issuer creates for each attempt, in /run/capsid/credentials/NAME"
    )]
    credentials: Vec<String>,

    #[arg(long = "ledger")]
    ledgers: Vec<Binding>,

    #[arg(short = 'w', long = "workdir")]
    working_directory: Option<String>,

    #[arg(short = 'u', long)]
    user: Option<String>,

    #[arg(long)]
    stop_signal: Option<Signal>,

    #[arg(long, conflicts_with = "readiness_file")]
    readiness_http: Option<String>,

    #[arg(long, conflicts_with = "readiness_http")]
    readiness_file: Option<String>,

    #[arg(short = 'p', long = "publish")]
    published_ports: Vec<PublishedPort>,

    #[arg(
        long = "expose",
        help = "A guest port that `capsid forward` reaches without a host listener"
    )]
    exposed_ports: Vec<NonZeroU16>,

    #[arg(
        long,
        value_delimiter = ',',
        help = "The kinds of the project's events the guest may read, separated by commas"
    )]
    events: Vec<event::Kind>,

    #[arg(
        long = "function",
        value_name = "NAME",
        help = "A function of the project that the guest may call"
    )]
    functions: Vec<Name>,

    #[arg(
        long = "durable",
        value_name = "CLASS",
        help = "A durable class of the project whose durables the guest may call"
    )]
    durables: Vec<Name>,

    #[arg(long = "mount")]
    mounts: Vec<VolumeMountRequest>,

    #[arg(long = "bundle")]
    bundles: Vec<bundle::Mount>,

    #[arg(
        long = "dataset",
        value_name = "NAME[:VERSION]=/TARGET",
        help = "A dataset to read, the newest version unless one is named; NAME:new writes a new version, published if the program ends well"
    )]
    datasets: Vec<dataset::Mount>,

    #[arg(long = "workspace")]
    workspaces: Vec<WorkspaceMountRequest>,

    #[arg(long)]
    network: Option<Selector>,

    #[arg(long = "private-service", requires = "network")]
    private_services: Vec<ServicePort>,

    #[arg(long = "allow-service", requires = "network")]
    allowed_services: Vec<ServicePort>,

    #[arg(
        long = "allow-caller",
        requires = "network",
        help = "Who may call the services this instance provides, as workload/NAME or instance/NAME; without one, every caller that allows them may"
    )]
    allowed_callers: Vec<Caller>,

    #[arg(
        long = "http-rule",
        requires = "network",
        value_parser = HttpRule::parse_flag,
        help = "An HTTP rule for a provided port, as 'SERVICE:PORT [METHOD,…] PATH [CALLER,…]'; a port with rules admits only the requests they match"
    )]
    http_rules: Vec<HttpRule>,

    #[arg(
        long,
        env = "CAPSID_EGRESS",
        help = "`none` unless --local, which shares this machine's network"
    )]
    pub(crate) egress: Option<EgressPolicy>,

    #[arg(long, conflicts_with = "egress")]
    egress_policy: Option<String>,

    #[arg(short = 'd', long)]
    detach: bool,

    #[arg(long = "rm")]
    pub(crate) auto_remove: bool,

    #[arg(long, default_value = "never")]
    restart: Policy,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long the instance may run, such as 30m or 2h"
    )]
    lifetime: Option<Duration>,

    #[arg(
        long = "init",
        value_name = "COMMAND",
        help = "A shell command that runs to completion before the application; repeat for several, which run in order"
    )]
    init: Vec<String>,

    #[arg(
        long,
        value_name = "COMMAND",
        help = "A shell command that runs when the instance stops, before the stop signal"
    )]
    pre_stop: Option<String>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How long a stop waits for the application to exit before it kills it, such as 30s"
    )]
    stop_grace: Option<Duration>,

    #[arg(
        long = "identity-token",
        value_name = "NAME=AUDIENCE",
        help = "A token for AUDIENCE that the guest agent writes to /run/capsid/identity/NAME.jwt and renews"
    )]
    identity_tokens: Vec<TokenFile>,

    #[arg(
        long,
        help = "An X.509 certificate naming the sandbox's SPIFFE ID, written under /run/capsid/identity and renewed"
    )]
    identity_certificate: bool,

    #[command(flatten)]
    request: RequestArgs,

    #[arg(long, default_value_t = 512)]
    memory_mib: u32,

    #[arg(long, default_value_t = 2048)]
    writable_mib: u32,

    #[arg(long, default_value_t = 1)]
    cpus: u8,

    #[arg(
        long,
        value_name = "KINDS[:COUNT]",
        help = "A GPU of one of these kinds, the first preferred, such as h100-80gb,a100-80gb:2, or any; `capsid node gpus` lists the kinds"
    )]
    gpu: Option<gpu::Request>,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = parse_mib,
        requires = "gpu",
        help = "The least memory of each GPU, such as 24GiB"
    )]
    gpu_memory: Option<u64>,

    #[arg(
        long,
        help = "The size of a container's /dev/shm, within its memory; 64 by default, and 1024 with a GPU"
    )]
    shm_mib: Option<u32>,

    #[arg(long, help = "`firecracker` unless --local, which runs `host`")]
    pub(crate) runtime: Option<Runtime>,

    #[arg(
        long,
        default_value_t = Priority::default(),
        help = "From 0 to 100. A higher priority may stop this instance to make room on a worker only when it is --preemptible"
    )]
    priority: Priority,

    #[arg(long)]
    preemptible: bool,

    #[arg(
        long = "tag",
        value_name = "KEY=VALUE",
        value_parser = parse::label,
        help = "A tag for your own accounting; `capsid usage --by tag --tag KEY` adds up each value"
    )]
    tags: Vec<(String, String)>,

    #[command(flatten)]
    placement: PlacementArgs,

    #[arg(last = true)]
    argv: Vec<String>,
}

enum Origin {
    Prepared(PathBuf),

    Image {
        image: String,
        pull_policy: PullPolicy,
        entrypoint: Option<String>,
    },
}

// The launch settings shared by a prepared image and an image reference,
// validated before anything is uploaded.
struct Settings {
    name: Name,
    auto_remove: bool,
    argv: Vec<String>,
    environment: BTreeMap<String, String>,
    secrets: secrets::Delivery,
    working_directory: Option<String>,
    user: Option<String>,
    stop_signal: Option<Signal>,
    readiness: Option<Probe>,
    restart: Policy,
    lifetime_ms: Option<u64>,
    init: Vec<InitStep>,
    pre_stop: Vec<String>,
    stop_grace_ms: Option<u64>,
    workspaces: Vec<WorkspaceMountRequest>,
    mounts: Vec<VolumeMountRequest>,
    bundles: Vec<bundle::Mount>,
    datasets: Vec<dataset::Mount>,
    published_ports: Vec<PublishedPort>,
    exposed_ports: Vec<NonZeroU16>,
    events: BTreeSet<event::Kind>,
    functions: BTreeSet<Name>,
    durables: BTreeSet<Name>,
    private_network: Option<Attachment>,
    egress: EgressPolicy,
    ledgers: Vec<Binding>,
    identity: Delivery,
    resources: Resources,
    runtime: Runtime,
    priority: Priority,
    preemptible: bool,
    tags: Labels,
    placement: Rules,
}

pub(crate) async fn run(args: RunArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let request_id = args.request.announce("run", output);
    let detach = args.detach;
    let origin = origin(&args)?;
    let settings = settings(client, args, request_id).await?;
    let auto_remove = settings.auto_remove;
    let creation = match origin {
        Origin::Prepared(path) => {
            let spec = prepared(client, &path, settings).await?;
            let request = CreateRequest { request_id, spec };
            client.post(route::INSTANCES, &request).await?
        }
        Origin::Image {
            image,
            pull_policy,
            entrypoint,
        } => {
            let request = RunRequest {
                request_id,
                run: run_spec(settings, image, pull_policy, entrypoint),
            };
            let response: RunResponse = client.post(route::RUNS, &request).await?;
            wait_run(client, request_id, response).await?
        }
    };
    output.progress(format_args!(
        "instance {} attempt {} operation {}",
        creation.instance.id, creation.instance.attempt, creation.operation.id
    ));

    let attempt = creation
        .operation
        .attempt
        .or(Some(creation.instance.attempt));
    wait_operation(client, creation.operation.clone(), output).await?;
    if detach {
        output.show(&creation, |out| {
            writeln!(out, "{}", creation.instance.spec.name)
        })?;
        return Ok(ExitCode::SUCCESS);
    }

    if matches!(creation.instance.observed, ObservedState::Removed)
        && creation.instance.completion.is_none()
    {
        return Err(Error::conflict(
            "instance was removed; retained logs and application outcome are unavailable",
        ));
    }

    let outcome = logs::follow(
        client,
        creation.instance.id,
        Follow {
            offset: 0,
            serial: false,
            stop_on_interrupt: true,
            attempt,
            output,
        },
    )
    .await?;
    if auto_remove {
        wait_removed(client, creation.instance.id).await?;
    }
    Ok(outcome)
}

fn origin(args: &RunArgs) -> Result<Origin> {
    match (&args.prepared, &args.image) {
        (Some(_), _) if args.entrypoint.is_some() => {
            Err(Error::invalid("--entrypoint applies to OCI image sources"))
        }
        (Some(path), None) => Ok(Origin::Prepared(path.clone())),
        (None, Some(image)) => Ok(Origin::Image {
            image: image.clone(),
            pull_policy: args.pull_policy,
            entrypoint: args.entrypoint.clone(),
        }),
        _ => Err(Error::invalid(
            "select exactly one image or --prepared source",
        )),
    }
}

async fn settings(client: &Client, args: RunArgs, request_id: RequestId) -> Result<Settings> {
    VolumeMountRequest::validate_all(&args.mounts)?;
    WorkspaceMountRequest::validate_all(&args.workspaces)?;
    bundle::Mount::validate_all(&args.bundles)?;
    let egress = match args.egress_policy {
        Some(selector) => egress::selection(client, &selector).await?,
        None => args.egress.unwrap_or_default(),
    };
    let private_network = private_network::attachment(
        client,
        args.network,
        args.private_services,
        args.allowed_services,
        args.allowed_callers,
        args.http_rules,
    )
    .await?;
    let environment = parse::pairs("--env", "NAME=VALUE", args.environment, |value| {
        Ok(value.to_owned())
    })?;
    let secrets = secrets::Delivery {
        environment: secret::parse_bindings("--secret-env", args.secret_environment)?,
        files: secret::parse_bindings("--secret-file", args.secret_files)?,
        credentials: secret::parse_credentials(args.credentials)?,
    };
    validate_secrets(&secrets, &environment)?;
    Binding::validate_all(&args.ledgers)?;
    PublishedPort::validate_all(&args.published_ports)?;
    args.restart.validate(args.auto_remove)?;
    let readiness = match (args.readiness_http, args.readiness_file) {
        (Some(value), _) => Some(Probe::http(&value)?),
        (_, Some(path)) => Some(Probe::File { path }),
        _ => None,
    };
    if let Some(probe) = &readiness {
        probe.validate()?;
    }

    Ok(Settings {
        name: match args.name {
            Some(name) => name,
            None => Name::create(format!("capsid-{request_id}"))?,
        },
        auto_remove: args.auto_remove,
        argv: args.argv,
        environment,
        secrets,
        working_directory: args.working_directory,
        user: args.user,
        stop_signal: args.stop_signal,
        readiness,
        restart: args.restart,
        lifetime_ms: args.lifetime.map(millis),
        init: args
            .init
            .into_iter()
            .zip(1..)
            .map(|(command, index)| InitStep {
                name: format!("init-{index}"),
                argv: shell(command),
                environment: BTreeMap::new(),
                user: None,
                working_directory: None,
                timeout_ms: None,
            })
            .collect(),
        pre_stop: args.pre_stop.map_or_default(shell),
        stop_grace_ms: args.stop_grace.map(millis),
        workspaces: args.workspaces,
        mounts: args.mounts,
        bundles: args.bundles,
        datasets: args.datasets,
        published_ports: args.published_ports,
        exposed_ports: args.exposed_ports,
        events: args.events.into_iter().collect(),
        functions: args.functions.into_iter().collect(),
        durables: args.durables.into_iter().collect(),
        private_network,
        egress,
        ledgers: args.ledgers,
        identity: Delivery {
            tokens: args.identity_tokens,
            certificate: args.identity_certificate,
        },
        resources: Resources {
            vcpus: args.cpus,
            memory_mib: args.memory_mib,
            writable_mib: args.writable_mib,
            gpu: args.gpu.map(|request| gpu::Request {
                memory_mib: args.gpu_memory.unwrap_or_default(),
                ..request
            }),
            shm_mib: args.shm_mib,
        },
        runtime: args.runtime.unwrap_or_default(),
        priority: args.priority,
        preemptible: args.preemptible,
        tags: Labels::from_pairs(args.tags)?,
        placement: args.placement.rules()?,
    })
}

fn shell(command: String) -> Vec<String> {
    vec!["/bin/sh".to_owned(), "-c".to_owned(), command]
}

fn run_spec(
    settings: Settings,
    image: String,
    pull_policy: PullPolicy,
    entrypoint: Option<String>,
) -> RunSpec {
    RunSpec {
        name: settings.name,
        auto_remove: settings.auto_remove,
        launch: Launch {
            placement: settings.placement,
            image,
            pull_policy,
            entrypoint,
            argv: settings.argv,
            environment: settings.environment,
            secrets: settings.secrets,
            working_directory: settings.working_directory,
            user: settings.user,
            stop_signal: settings.stop_signal,
            readiness: settings.readiness,
            liveness: None,
            restart: settings.restart,
            lifetime_ms: settings.lifetime_ms,
            init: settings.init,
            sidecars: Vec::new(),
            pre_stop: settings.pre_stop,
            stop_grace_ms: settings.stop_grace_ms,
            workspaces: settings.workspaces,
            mounts: settings.mounts,
            bundles: settings.bundles,
            datasets: settings.datasets,
            published_ports: settings.published_ports,
            exposed_ports: settings.exposed_ports,
            events: settings.events,
            functions: settings.functions,
            durables: settings.durables,
            private_network: settings.private_network,
            egress: settings.egress,
            ledgers: settings.ledgers,
            children: None,
            identity: settings.identity,
            resources: settings.resources,
            runtime: settings.runtime,
            priority: settings.priority,
            preemptible: settings.preemptible,
            tags: settings.tags,
        },
    }
}

// Uploads a prepared image directory to the daemon, artifacts first.
async fn import(client: &Client, path: &Path) -> Result<(ContentDigest, PreparedImage)> {
    let image = PreparedImage::load(path)?;
    for artifact in [&image.kernel, &image.runtime, &image.application] {
        client
            .upload_artifact(&artifact.digest, &artifact.path, artifact.size_bytes)
            .await?;
    }

    let id = client
        .publish_prepared_image(image.transfer_manifest()?)
        .await?;
    Ok((id, image))
}

// A prepared image carries its own process defaults; flags override them.
async fn prepared(client: &Client, path: &Path, settings: Settings) -> Result<InstanceSpec> {
    let (image, prepared) = import(client, path).await?;
    let mut process = prepared.process;
    if settings.readiness.is_some() {
        process.readiness = settings.readiness;
    }

    if let Some(path) = settings.working_directory {
        process.working_directory = path;
    }

    if let Some(user) = settings.user {
        process.user = user;
    }

    if let Some(signal) = settings.stop_signal {
        process.stop_signal = signal;
    }

    process.init = settings.init;
    process.pre_stop = settings.pre_stop;
    if let Some(grace) = settings.stop_grace_ms {
        process.stop_grace_ms = grace;
    }

    process.validate()?;
    let mut environment = prepared.env;
    environment.retain(|name, _| !settings.secrets.environment.contains_key(name));
    environment.extend(settings.environment);
    Ok(InstanceSpec {
        image_mib: 0,
        workspaces: resolve_workspaces(client, &settings.workspaces).await?,
        mounts: resolve_mounts(client, &settings.mounts).await?,
        bundles: settings.bundles,
        datasets: settings.datasets,
        private_network: settings.private_network,
        secrets: settings.secrets,
        ledgers: settings.ledgers,
        children: None,
        restart: settings.restart,
        lifetime_ms: settings.lifetime_ms,
        auto_remove: settings.auto_remove,
        egress: settings.egress,
        published_ports: settings.published_ports,
        exposed_ports: settings.exposed_ports,
        events: settings.events,
        functions: settings.functions,
        durables: settings.durables,
        name: settings.name,
        image,
        argv: if settings.argv.is_empty() {
            prepared.argv
        } else {
            settings.argv
        },
        environment,
        process,
        resources: settings.resources,
        runtime: settings.runtime,
        identity: settings.identity,
        placement: settings.placement,
        priority: settings.priority,
        preemptible: settings.preemptible,
        tags: settings.tags,
    })
}

async fn resolve_mounts(
    client: &Client,
    mounts: &[VolumeMountRequest],
) -> Result<Vec<VolumeMount>> {
    let mut selected = Vec::new();
    for mount in mounts {
        let selector: Selector = mount.volume.parse()?;
        let inspection: volume::Inspection = client.get(&route::volume(&selector)).await?;
        selected.push(VolumeMount {
            volume: inspection.volume.id,
            target: mount.target.clone(),
            read_only: mount.read_only,
        });
    }
    Ok(selected)
}

async fn resolve_workspaces(
    client: &Client,
    mounts: &[WorkspaceMountRequest],
) -> Result<Vec<WorkspaceMount>> {
    let mut selected = Vec::new();
    for mount in mounts {
        let selector: Selector = mount.workspace.parse()?;
        let inspection: workspace::Inspection = client.get(&route::workspace(&selector)).await?;
        selected.push(WorkspaceMount {
            workspace: inspection.workspace.id,
            target: mount.target.clone(),
            access: mount.access,
        });
    }
    Ok(selected)
}

// Starts an instance that a command drives afterwards, and waits until it runs.
pub(crate) async fn start(client: &Client, run: RunSpec, output: Output) -> Result<Instance> {
    let request_id = RequestId::new();
    let request = RunRequest { request_id, run };
    let response: RunResponse = client.post(route::RUNS, &request).await?;
    let creation = wait_run(client, request_id, response).await?;
    wait_operation(client, creation.operation, output).await?;
    Ok(creation.instance)
}

async fn wait_run(client: &Client, request: RequestId, response: RunResponse) -> Result<Creation> {
    let path = route::run(request);
    let mut observed = wait::Observed::new(client, path, response);
    let mut previous = None;
    wait::until_changed(
        client,
        RUN_TIMEOUT,
        async || {
            let intent = match observed.next().await? {
                RunResponse::Created(creation) => return Ok(Some(*creation)),
                RunResponse::Pending(intent) => intent,
            };
            match intent.state {
                run::State::Pending { stage, blocked } => {
                    let status = match (stage, blocked) {
                        (RunStage::Capacity, Some(blocked)) => blocked.reason,
                        _ => stage_name(stage).to_owned(),
                    };
                    if previous.as_ref() != Some(&status) {
                        eprintln!("run request {request}: {status}");
                        previous = Some(status);
                    }
                    Ok(None)
                }
                run::State::Failed { reason } => Err(Error::internal(reason)),
                run::State::Cancelled => Err(Error::conflict(
                    "run request was cancelled; use a new request ID for a new launch",
                )),
                run::State::Created { .. } => Err(Error::internal(
                    "run request committed without its creation result",
                )),
            }
        },
        || format!("run request {request} is still pending; retry with the same --request-id"),
    )
    .await
}

fn stage_name(stage: RunStage) -> &'static str {
    match stage {
        RunStage::Capacity => "waiting for a worker with room",
        RunStage::Quota => "waiting for room in the project's quota",
        stage => stage.as_str(),
    }
}

async fn wait_removed(client: &Client, instance: InstanceId) -> Result<()> {
    let path = route::instance(instance);
    wait::until_changed(
        client,
        REMOVAL_TIMEOUT,
        async || {
            let current: Instance = client.get(&path).await?;
            Ok(matches!(current.observed, ObservedState::Removed).then_some(()))
        },
        || {
            format!(
                "application ended but automatic cleanup remains pending; inspect instance {instance}"
            )
        },
    )
    .await
}
