use std::{io::Write, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, InstanceId, Launch, Name, ObservedState, PublishedPort, PullPolicy, RequestId,
    Resources, RunSpec, Runtime, Validate, VolumeMountRequest, WorkspaceMountRequest,
    api::{Creation, RunRequest, route},
    bucket, bundle, ca,
    checkpoint::{PageCache, Settings},
    cluster::Labels,
    dataset, event, gpu, kms,
    ledger::Binding,
    placement::Priority,
    private_network::{Attachment, Caller, HttpRule, ServicePort},
    project::parse_mib,
    restart::Policy,
    run::{self, RunResponse, RunStage},
    standby::Standby,
};
use capsid_protocol::{
    Probe, Signal,
    identity::{CertificateFile, Delivery, TokenFile},
    lifecycle::{Command, InitStep},
    secrets,
};
use clap::Args;
use tokio::signal::unix::{SignalKind, signal};

use crate::{
    cli::{PlacementArgs, RequestArgs, parse},
    egress::EgressArgs,
    instance::{
        Change, cancel_run, change,
        logs::{self, Follow},
        shell,
        terminal::Sink,
        wait_operation,
    },
    output::Output,
    private_network::AttachmentArgs,
    runtime, secret,
    wait::{self, Progress},
};

const RUN_TIMEOUT: Duration = Duration::from_secs(300);

const REMOVAL_TIMEOUT: Duration = Duration::from_secs(45);

const NAME_DIGITS: usize = 8;

// How checkpoints of a new sandbox are made.
#[derive(Clone, Copy, Args)]
pub(crate) struct CheckpointArgs {
    #[arg(
        long,
        value_name = "WHAT",
        default_value_t,
        hide_default_value = true,
        help = "What a checkpoint does with the files that the guest has cached: `drop` makes it smaller, `keep` the first reads after a restore faster; by default they are dropped if the sandbox stops or sleeps, and kept if it runs on"
    )]
    page_cache: PageCache,

    #[arg(
        long,
        help = "Note which memory changes, so that a checkpoint of the running sandbox pauses it for less time; its last checkpoint stays on the worker meanwhile"
    )]
    track_changes: bool,
}

impl CheckpointArgs {
    pub(crate) fn settings(self) -> Settings {
        Settings {
            page_cache: self.page_cache,
            track_changes: self.track_changes,
        }
    }
}

#[derive(Args)]
#[command(mut_arg("egress", |arg| arg.help(
    "Where it may connect: `none`, which is the default without --local, or `public`"
)))]
pub(crate) struct RunArgs {
    #[arg(long, help = "A name to call the instance by")]
    pub(crate) name: Option<Name>,

    #[arg(
        long,
        conflicts_with_all = ["node", "detach"],
        help = "Run the image on this machine, through a daemon of its own that stops when the run ends: in a Firecracker VM, or in gVisor if the machine has no KVM, or with --runtime host as an unisolated process of this user"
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

    #[arg(
        long = "pull",
        default_value = "missing",
        help = "Whether to pull an image that isn't here"
    )]
    pull_policy: PullPolicy,

    #[arg(long, help = "Replace the image's entrypoint")]
    entrypoint: Option<String>,

    #[arg(
        short = 'e',
        long = "env",
        value_name = "NAME=VALUE",
        help = "A variable for the command; repeat for several"
    )]
    environment: Vec<String>,

    #[arg(
        long,
        help = "The image has a VNC server on port 5900; a route with --screens shows it"
    )]
    screen: bool,

    #[arg(
        long = "secret-env",
        value_name = "ENV=SECRET[@REVISION]",
        help = "A variable whose value is a secret of the project"
    )]
    secret_environment: Vec<String>,

    #[arg(
        long = "secret-file",
        value_name = "FILE=SECRET[@REVISION][:SIGNAL]",
        help = "A secret as a file under /run/capsid/secrets, with a signal the process gets when it changes"
    )]
    secret_files: Vec<String>,

    #[arg(
        long = "credential",
        value_name = "NAME=ISSUER",
        help = "A database user the issuer creates for each attempt, in /run/capsid/credentials/NAME"
    )]
    credentials: Vec<String>,

    #[arg(
        long = "ledger",
        help = "A ledger the sandbox reads and writes, as NAME, or NAME:read to only read it"
    )]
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

    #[arg(
        short = 'w',
        long = "workdir",
        value_name = "PATH",
        help = "The directory the command starts in"
    )]
    working_directory: Option<String>,

    #[arg(short = 'u', long, help = "The user the command runs as")]
    user: Option<String>,

    #[arg(long, help = "The signal that stops the program, such as TERM or 15")]
    stop_signal: Option<Signal>,

    #[arg(
        long,
        conflicts_with = "readiness_file",
        help = "Ready once this answers, as PORT:/path"
    )]
    readiness_http: Option<String>,

    #[arg(
        long,
        conflicts_with = "readiness_http",
        help = "Ready once this file exists"
    )]
    readiness_file: Option<String>,

    #[arg(
        short = 'p',
        long = "publish",
        value_name = "[IPv4:]HOST_PORT:GUEST_PORT",
        help = "Publish a port of the instance; repeat for several"
    )]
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

    #[arg(
        long = "mount",
        value_name = "volume=NAME,target=/PATH[,mode=ro]",
        help = "Mount a volume; repeat for several"
    )]
    mounts: Vec<VolumeMountRequest>,

    #[arg(
        long = "bundle",
        value_name = "ID:/TARGET",
        help = "Mount a bundle; repeat for several"
    )]
    bundles: Vec<bundle::Mount>,

    #[arg(
        long = "dataset",
        value_name = "NAME[:VERSION]=/TARGET",
        help = "A dataset to read, the newest version unless one is named; NAME:new writes a new version, published if the program ends well"
    )]
    datasets: Vec<dataset::Mount>,

    #[arg(
        long = "workspace",
        value_name = "workspace=NAME,target=/PATH[,mode=rw]",
        help = "Mount a shared workspace; repeat for several"
    )]
    workspaces: Vec<WorkspaceMountRequest>,

    #[command(flatten)]
    network: AttachmentArgs,

    #[arg(
        long = "private-service",
        requires = "network",
        value_name = "NAME:PORT",
        help = "A service of the network that the instance provides; repeat for several"
    )]
    private_services: Vec<ServicePort>,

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

    #[command(flatten)]
    pub(crate) egress: EgressArgs,

    #[arg(
        short = 'd',
        long,
        help = "Return once the instance started, without following it"
    )]
    detach: bool,

    #[arg(long = "rm", help = "Remove the instance when it ends")]
    pub(crate) auto_remove: bool,

    #[arg(
        long,
        default_value = "never",
        help = "When to start the instance again after it ends"
    )]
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
        help = "Keep a copy of the sandbox on a second worker, where it continues if its own is gone: `asleep` while it sleeps, or `always`, which also saves it while it runs and continues from the last save"
    )]
    standby: Standby,

    #[arg(
        long,
        value_parser = parse::duration,
        requires = "standby",
        help = "How long after one save a sandbox with `--standby always` gets the next, such as 10m; 5m by default"
    )]
    standby_every: Option<Duration>,

    #[command(flatten)]
    checkpoint: CheckpointArgs,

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

    #[arg(long, default_value_t = 512, help = "The instance's memory")]
    memory_mib: u32,

    #[arg(
        long,
        conflicts_with = "auto_remove",
        help = "The memory that the instance has for sure, all of it by default. On a worker with `--memory-overcommit`, more instances fit with less; the rest comes while the worker has some, and an instance may sleep to make room"
    )]
    memory_reserve_mib: Option<u32>,

    #[arg(
        long,
        default_value_t = 2048,
        help = "The size of the disk that takes the instance's writes"
    )]
    writable_mib: u32,

    #[arg(
        long,
        help = "Let the instance run containers of its own, with BuildKit or Podman, which keep them under /var/lib/containers"
    )]
    containers: bool,

    #[arg(long, default_value_t = 1, help = "The instance's virtual CPUs")]
    cpus: u8,

    #[arg(
        long,
        value_name = "KINDS[:COUNT]",
        help = "A GPU of one of these kinds, the first preferred, such as h100-80gb,a100-80gb:2, or any; `capsid node gpus` lists the kinds"
    )]
    pub(crate) gpu: Option<gpu::Request>,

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
        help = "`firecracker` by default, or `gvisor` with --gpu or if no worker has KVM; --local also takes `host`"
    )]
    pub(crate) runtime: Option<Runtime>,

    #[arg(
        long,
        default_value_t = Priority::default(),
        help = "From 0 to 100. A higher priority may stop this instance to make room on a worker only when it is --preemptible"
    )]
    priority: Priority,

    #[arg(
        long,
        help = "Let an instance with a higher priority stop this one to take its room"
    )]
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
    let request = prepare(client, args, output).await?;
    let creation = submit(client, request, output).await?;
    output.progress(format_args!(
        "instance {} attempt {} operation {}",
        creation.instance.id, creation.instance.attempt, creation.operation.id
    ));
    wait_operation(client, creation.operation.clone(), output).await?;
    Ok(creation)
}

// The request that starts what `args` describe.
pub(crate) async fn prepare(client: &Client, args: RunArgs, output: Output) -> Result<RunRequest> {
    let request_id = args.request.announce("run", output);
    let run = run_spec(client, args, request_id).await?;
    Ok(RunRequest { request_id, run })
}

async fn run_spec(client: &Client, args: RunArgs, request_id: RequestId) -> Result<RunSpec> {
    let egress = args.egress.choice(client).await?.unwrap_or_default();
    let private_network = args.network.attachment().map(|attachment| Attachment {
        provide: args.private_services,
        callers: args.allowed_callers,
        http: args.http_rules,
        ..attachment
    });
    let readiness = match (args.readiness_http, args.readiness_file) {
        (Some(value), _) => Some(Probe::http(&value)?),
        (_, Some(path)) => Some(Probe::File { path }),
        _ => None,
    };
    let init = args
        .init
        .into_iter()
        .zip(1..)
        .map(|(text, index)| InitStep {
            name: format!("init-{index}"),
            command: Command::new(shell::command(text)),
            timeout_ms: None,
        })
        .collect();
    let runtime = runtime::choose(client, args.runtime, args.gpu.is_some()).await?;
    let launch = Launch {
        image: args.image,
        pull_policy: Some(args.pull_policy),
        entrypoint: args.entrypoint,
        argv: args.argv,
        environment: parse::variables("--env", args.environment)?,
        secrets: secrets::Delivery {
            environment: secret::parse_bindings("--secret-env", args.secret_environment)?,
            files: secret::parse_bindings("--secret-file", args.secret_files)?,
            credentials: secret::parse_credentials(args.credentials)?,
        },
        working_directory: args.working_directory,
        user: args.user,
        stop_signal: args.stop_signal,
        readiness,
        liveness: None,
        restart: args.restart,
        lifetime_ms: args.lifetime.map(millis),
        init,
        sidecars: Vec::new(),
        pre_stop: args.pre_stop.map_or_default(shell::command),
        stop_grace_ms: args.stop_grace.map(millis),
        containers: args.containers,
        workspaces: args.workspaces,
        mounts: args.mounts,
        bundles: args.bundles,
        published_ports: args.published_ports,
        exposed_ports: Vec::new(),
        screen: args.screen,
        events: args.events.into_iter().collect(),
        functions: args.functions.into_iter().collect(),
        durables: args.durables.into_iter().collect(),
        private_network,
        egress,
        ledgers: args.ledgers,
        buckets: args.buckets,
        kms: args.kms,
        ca: args.ca,
        children: None,
        identity: Delivery {
            tokens: args.identity_tokens,
            certificate: args.identity_certificate,
            certificates: args.certificates,
        },
        resources: Resources {
            vcpus: args.cpus,
            memory_mib: args.memory_mib,
            memory_reserve_mib: args.memory_reserve_mib,
            writable_mib: args.writable_mib,
            gpu: args.gpu.map(|request| gpu::Request {
                memory_mib: args.gpu_memory.unwrap_or_default(),
                ..request
            }),
            shm_mib: args.shm_mib,
        },
        runtime,
        placement: args.placement.rules()?,
        priority: args.priority,
        preemptible: args.preemptible,
        checkpoint: args.checkpoint.settings(),
        datasets: args.datasets,
        tags: Labels::from_pairs(args.tags)?,
    };
    let run = RunSpec {
        name: match args.name {
            Some(name) => name,
            None => Name::create(format!("capsid-{request_id}"))?,
        },
        auto_remove: args.auto_remove,
        sleep_after_ms: args.sleep_after.map(millis),
        standby: args.standby,
        standby_every_ms: args.standby_every.map(millis),
        launch,
    };
    run.validate()?;
    Ok(run)
}

// `PREFIX-XXXXXXXX`, for what someone runs without naming it.
pub(crate) fn unique_name(prefix: &str) -> String {
    format!("{prefix}-{}", &RequestId::new().to_string()[..NAME_DIGITS])
}

// A run of `launch` for one command, which is removed when it ends.
pub(crate) fn throwaway(prefix: &str, launch: Launch) -> Result<RunSpec> {
    Ok(RunSpec {
        auto_remove: true,
        ..RunSpec::new(unique_name(prefix).parse()?, launch)
    })
}

// Sends the run and waits until its instance is created.
async fn submit(client: &Client, request: RunRequest, output: Output) -> Result<Creation> {
    let response: RunResponse = client.post(route::RUNS, &request).await?;
    wait_run(client, request.request_id, response, output).await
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
pub(crate) async fn start(
    client: &Client,
    request: RunRequest,
    output: Output,
) -> Result<Instance> {
    let creation = submit(client, request, output).await?;
    wait_operation(client, creation.operation, output).await?;
    Ok(creation.instance)
}

// Whether an instance that was started is ready.
pub(crate) fn ready(instance: &Instance) -> Result<bool> {
    if !instance.serves_traffic() && !instance.is_running() {
        return Err(Error::conflict(format!(
            "{0} ended before it was ready; see `capsid logs {0}`",
            instance.spec.name
        )));
    }
    Ok(instance.serves_traffic())
}

// Waits until an instance that runs is ready too.
pub(crate) async fn wait_ready(
    client: &Client,
    instance: InstanceId,
    timeout: Duration,
) -> Result<Instance> {
    let path = route::instance(instance);
    wait::until_changed(
        client,
        timeout,
        async || {
            let current: Instance = client.get(&path).await?;
            Ok(ready(&current)?.then_some(current))
        },
        || format!("instance {instance} runs but isn't ready; see `capsid logs {instance}`"),
    )
    .await
}

// Starts `run` for `work` to drive, then stops it, which removes a throwaway.
pub(crate) async fn with_sandbox<T>(
    client: &Client,
    run: RunSpec,
    output: Output,
    work: impl AsyncFnOnce(&Instance) -> Result<T>,
) -> Result<T> {
    let request = RunRequest {
        request_id: RequestId::new(),
        run,
    };
    let sandbox = start(client, request, output).await?;
    let worked = work(&sandbox).await;
    finish(client, &sandbox, worked, output).await
}

// Stops a sandbox after some work in it, whose error is reported ahead of the
// stop's.
pub(crate) async fn finish<T>(
    client: &Client,
    sandbox: &Instance,
    worked: Result<T>,
    output: Output,
) -> Result<T> {
    let request = RequestId::new();
    let stopped = change(client, sandbox.id, Change::Stop, request, None, output).await;
    let value = worked?;
    stopped?;
    Ok(value)
}

// Runs `run` in the foreground: its output streams until it ends, an
// interrupt stops it, and its exit status is the command's. Returns the
// instance with the status, or none when an interrupt came before a worker had
// room for it.
pub(crate) async fn foreground(
    client: &Client,
    run: RunSpec,
    output: Output,
) -> Result<Option<(Instance, ExitCode)>> {
    let auto_remove = run.auto_remove;
    let request_id = RequestId::new();
    let request = RunRequest { request_id, run };
    let mut interrupts = signal(SignalKind::interrupt())?;
    let creation = tokio::select! {
        creation = submit(client, request, output) => creation?,
        _ = interrupts.recv() => {
            cancel_run(client, request_id).await?;
            return Ok(None);
        }
    };
    wait_operation(client, creation.operation.clone(), output).await?;
    let outcome = follow_to_end(client, &creation, auto_remove, output).await?;
    Ok(Some((creation.instance, outcome)))
}

async fn wait_run(
    client: &Client,
    request: RequestId,
    response: RunResponse,
    output: Output,
) -> Result<Creation> {
    let path = route::run(request);
    let mut observed = wait::Observed::new(client, path, response);
    let mut previous = None;
    let mut changes = wait::Changes::create(client, RUN_TIMEOUT).await?;
    loop {
        let response = observed.next().await?;
        if response.awaits_image() {
            changes.start_over();
        }

        match run_progress(response)? {
            Progress::Done(creation) => return Ok(creation),
            Progress::Pending(status) if previous.as_ref() != Some(&status) => {
                output.progress(format_args!("run request {request}: {status}"));
                previous = Some(status);
            }
            Progress::Pending(_) => {}
        }

        if !changes.next().await? {
            return Err(Error::timed_out(format!(
                "run request {request} is still pending; retry with the same --request-id"
            )));
        }
    }
}

// The instance that a run request created.
pub(crate) fn run_progress(response: RunResponse) -> Result<Progress<Creation>> {
    let intent = match response {
        RunResponse::Created(creation) => return Ok(Progress::Done(*creation)),
        RunResponse::Pending(intent) => intent,
    };
    match intent.state {
        run::State::Pending { stage, blocked } => Ok(Progress::Pending(match (stage, blocked) {
            (RunStage::Capacity, Some(blocked)) => blocked.reason,
            _ => stage_name(stage).to_owned(),
        })),
        run::State::Failed { reason } => Err(Error::internal(reason)),
        run::State::Cancelled => Err(Error::conflict(
            "run request was cancelled; use a new request ID for a new launch",
        )),
        run::State::Created { .. } => Err(Error::internal(
            "run request committed without its creation result",
        )),
    }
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
