use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, InstanceId, Launch, Name, ObservedState, PublishedPort, PullPolicy,
    RequestId, Resources, RunSpec, Runtime, Selector, Standby, VolumeMountRequest,
    WorkspaceMountRequest,
    api::{Creation, RunRequest, route},
    bucket, bundle, ca,
    cluster::Labels,
    dataset, event, gpu, kms,
    ledger::Binding,
    placement::{Priority, Rules},
    private_network::{Attachment, Caller, HttpRule, ServicePort},
    project::parse_mib,
    restart::Policy,
    run::{self, RunResponse, RunStage},
    validate_secrets,
};
use capsid_protocol::{
    Probe, Signal,
    identity::{CertificateFile, Delivery, TokenFile},
    lifecycle::InitStep,
    secrets,
};
use clap::Args;

use crate::{
    cli::{PlacementArgs, RequestArgs, parse},
    egress,
    instance::{
        Change, change,
        logs::{self, Follow},
        terminal::Sink,
        wait_operation,
    },
    output::Output,
    private_network, secret, wait,
};

const RUN_TIMEOUT: Duration = Duration::from_secs(420);

const REMOVAL_TIMEOUT: Duration = Duration::from_secs(45);

// What a sandbox that commands drive runs between them.
pub(crate) const IDLE: &str = "while :; do sleep 3600; done";

#[derive(Args)]
pub(crate) struct RunArgs {
    #[arg(long)]
    pub(crate) name: Option<Name>,

    #[arg(
        long,
        conflicts_with_all = ["node", "detach"],
        help = "Run the image on this machine, through a daemon of its own that stops when the run ends: in a Firecracker VM, confined unless this is root, or with --runtime host as an unisolated process of this user"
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
        help = "The guest asset bundle whose kernel and agent a --local run starts"
    )]
    pub(crate) guest_assets: Option<PathBuf>,

    pub(crate) image: String,

    #[arg(long = "pull", default_value = "missing")]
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

    #[arg(
        long = "bucket",
        help = "A bucket the sandbox reads and writes, as NAME, or NAME:read to only read it"
    )]
    buckets: Vec<bucket::Binding>,

    #[arg(
        long = "kms",
        help = "A KMS key the sandbox uses, as NAME, or NAME:encrypt for only what reveals no plaintext and signs nothing"
    )]
    kms: Vec<kms::Binding>,

    #[arg(
        long = "ca",
        help = "A certificate authority of the project the sandbox issues from, as NAME, or NAME:trust to only read its roots"
    )]
    ca: Vec<ca::Binding>,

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
        help = "`none` unless --local, which gives public egress"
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
        long,
        value_parser = parse::duration,
        conflicts_with = "auto_remove",
        help = "Sleep after this long with nothing attached and no command running, such as 10m; the next exec, attach, file operation, SSH session, or connection to one of its ports wakes the sandbox"
    )]
    sleep_after: Option<Duration>,

    #[arg(
        long,
        default_value_t,
        hide_default_value = true,
        value_name = "WHEN",
        conflicts_with = "auto_remove",
        help = "Keep a copy of the sandbox on a second worker, where it goes on if its own is gone: `asleep` while it sleeps, or `always`, which also saves it while it runs; it then goes back to its last save"
    )]
    standby: Standby,

    #[arg(
        long,
        value_parser = parse::duration,
        requires = "standby",
        help = "How long after one save a sandbox with `--standby always` gets the next, such as 10m; 5m by default"
    )]
    standby_every: Option<Duration>,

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

    #[arg(
        long = "certificate",
        value_name = "NAME=CA:DNS[,DNS...]",
        help = "A certificate of a project authority for the names, written under /run/capsid/certificates/NAME and renewed"
    )]
    certificates: Vec<CertificateFile>,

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

    #[arg(
        long,
        help = "`firecracker` by default; --local also takes `gvisor` and `host`"
    )]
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

// The launch settings, validated before the run is sent.
struct Settings {
    name: Name,
    auto_remove: bool,
    sleep_after_ms: Option<u64>,
    standby: Standby,
    standby_every_ms: Option<u64>,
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
    events: BTreeSet<event::Kind>,
    functions: BTreeSet<Name>,
    durables: BTreeSet<Name>,
    private_network: Option<Attachment>,
    egress: EgressPolicy,
    ledgers: Vec<Binding>,
    buckets: Vec<bucket::Binding>,
    kms: Vec<kms::Binding>,
    ca: Vec<ca::Binding>,
    identity: Delivery,
    resources: Resources,
    runtime: Runtime,
    priority: Priority,
    preemptible: bool,
    tags: Labels,
    placement: Rules,
}

pub(crate) async fn run(args: RunArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let detach = args.detach;
    let auto_remove = args.auto_remove;
    let creation = launch(client, args, output).await?;
    if detach {
        output.show(&creation, |out| {
            writeln!(out, "{}", creation.instance.spec.name)
        })?;
        return Ok(ExitCode::SUCCESS);
    }

    follow_to_end(client, &creation, auto_remove, output).await
}

// Submits the run and waits until its instance is created and launched.
pub(crate) async fn launch(client: &Client, args: RunArgs, output: Output) -> Result<Creation> {
    let request_id = args.request.announce("run", output);
    let image = args.image.clone();
    let pull_policy = args.pull_policy;
    let entrypoint = args.entrypoint.clone();
    let settings = settings(client, args, request_id).await?;
    let run = run_spec(settings, image, pull_policy, entrypoint);
    let creation = submit(client, request_id, run).await?;
    output.progress(format_args!(
        "instance {} attempt {} operation {}",
        creation.instance.id, creation.instance.attempt, creation.operation.id
    ));
    wait_operation(client, creation.operation.clone(), output).await?;
    Ok(creation)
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
    bucket::Binding::validate_all(&args.buckets)?;
    kms::Binding::validate_all(args.kms.iter())?;
    ca::Binding::validate_all(args.ca.iter())?;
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
        sleep_after_ms: args.sleep_after.map(millis),
        standby: args.standby,
        standby_every_ms: args.standby_every.map(millis),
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
        events: args.events.into_iter().collect(),
        functions: args.functions.into_iter().collect(),
        durables: args.durables.into_iter().collect(),
        private_network,
        egress,
        ledgers: args.ledgers,
        buckets: args.buckets,
        kms: args.kms,
        ca: args.ca,
        identity: Delivery {
            tokens: args.identity_tokens,
            certificate: args.identity_certificate,
            certificates: args.certificates,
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
        sleep_after_ms: settings.sleep_after_ms,
        standby: settings.standby,
        standby_every_ms: settings.standby_every_ms,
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
            exposed_ports: Vec::new(),
            events: settings.events,
            functions: settings.functions,
            durables: settings.durables,
            private_network: settings.private_network,
            egress: settings.egress,
            ledgers: settings.ledgers,
            buckets: settings.buckets,
            kms: settings.kms,
            ca: settings.ca,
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

// Sends the run and waits until its instance is created.
async fn submit(client: &Client, request_id: RequestId, run: RunSpec) -> Result<Creation> {
    let request = RunRequest { request_id, run };
    let response: RunResponse = client.post(route::RUNS, &request).await?;
    wait_run(client, request_id, response).await
}

// Streams a launched instance's output until it ends, and waits for its
// removal when the run removes it. Returns the application's exit status.
async fn follow_to_end(
    client: &Client,
    creation: &Creation,
    auto_remove: bool,
    output: Output,
) -> Result<ExitCode> {
    if matches!(creation.instance.observed, ObservedState::Removed)
        && creation.instance.completion.is_none()
    {
        return Err(Error::conflict(
            "instance was removed; retained logs and application outcome are unavailable",
        ));
    }

    let attempt = creation
        .operation
        .attempt
        .or(Some(creation.instance.attempt));
    let outcome = logs::follow(
        client,
        creation.instance.id,
        Follow {
            offset: 0,
            serial: false,
            stop_on_interrupt: true,
            attempt,
            // The application's output is its own, even under `--json`.
            sink: Sink::Streams,
            output,
        },
    )
    .await?;
    if auto_remove {
        wait_removed(client, creation.instance.id).await?;
    }
    Ok(outcome)
}

// Starts an instance that a command drives afterwards, and waits until it runs.
pub(crate) async fn start(client: &Client, run: RunSpec, output: Output) -> Result<Instance> {
    let creation = submit(client, RequestId::new(), run).await?;
    wait_operation(client, creation.operation, output).await?;
    Ok(creation.instance)
}

// Starts a sandbox of `launch` named `PREFIX-XXXXXXXX` that idles while
// `work` drives it, then stops it, which removes it. The work's error is
// reported ahead of the stop's.
pub(crate) async fn with_sandbox<T>(
    client: &Client,
    prefix: &str,
    mut launch: Launch,
    output: Output,
    work: impl AsyncFnOnce(&Instance) -> Result<T>,
) -> Result<T> {
    launch.entrypoint = Some("/bin/sh".to_owned());
    launch.argv = vec!["-c".to_owned(), IDLE.to_owned()];
    let request = RequestId::new().to_string();
    let run = RunSpec {
        name: format!("{prefix}-{}", &request[..8]).parse()?,
        auto_remove: true,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        launch,
    };
    let sandbox = start(client, run, output).await?;
    let worked = work(&sandbox).await;
    let stopped = change(
        client,
        sandbox.id,
        Change::Stop,
        RequestId::new(),
        None,
        output,
    )
    .await;
    let value = worked?;
    stopped?;
    Ok(value)
}

// Runs `run` in the foreground: its output streams until it ends, an
// interrupt stops it, and its exit status is the command's. Returns the
// instance with the status.
pub(crate) async fn foreground(
    client: &Client,
    run: RunSpec,
    output: Output,
) -> Result<(Instance, ExitCode)> {
    let auto_remove = run.auto_remove;
    let creation = submit(client, RequestId::new(), run).await?;
    wait_operation(client, creation.operation.clone(), output).await?;
    let outcome = follow_to_end(client, &creation, auto_remove, output).await?;
    Ok((creation.instance, outcome))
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
