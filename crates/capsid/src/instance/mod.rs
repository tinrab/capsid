pub(crate) mod command;
mod copy;
pub(crate) mod create;
pub(crate) mod exec;
pub(crate) mod files;
pub(crate) mod forward;
mod group_logs;
mod link;
pub(crate) mod local;
pub(crate) mod logs;
pub(crate) mod screen;
mod set;
pub(crate) mod shell;
pub(crate) mod terminal;

use std::{fmt::Display, io::Write, process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    Attempt, AttemptId, Instance, ObservedState, Operation, OperationKind, OperationState,
    RequestId, Selector, StartupStage,
    api::{InstanceRequest, RemoveRequest, route},
    issuer::Credential,
    relocation::{Relocation, State},
    run::{RunIntent, RunResponse, State as RunState},
    time::UnixMillis,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{MoveArgs, RequestArgs, TargetArgs, TimeoutArgs, WaitArgs, parse},
    instance::terminal::Sink,
    output::{self, Output, Table, joined, or_dash},
    wait::{self, Progress},
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(45);

// From when the worker has the files that the instance starts from.
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(300);

const MOVE_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Run an image in a new sandbox and follow it to its end")]
    Run(Box<create::RunArgs>),

    #[command(about = "List the instances")]
    Ps {
        #[arg(
            long = "tag",
            value_name = "KEY=VALUE",
            value_parser = parse::label,
            help = "Only those with this tag; repeat for several, which they must all have"
        )]
        tags: Vec<(String, String)>,
    },

    #[command(about = "Show an instance, one of its attempts, or the request that created it")]
    Inspect {
        target: Selector,

        #[arg(long, conflicts_with = "request", help = "Show this attempt")]
        attempt: Option<AttemptId>,

        #[arg(long, help = "Show the run request that TARGET names by its ID")]
        request: bool,

        #[arg(
            long,
            conflicts_with_all = ["request", "attempt"],
            help = "The database users issuers made for the instance's attempts"
        )]
        credentials: bool,
    },

    #[command(about = "List an instance's starts and how each ended")]
    Attempts(TargetArgs),

    #[command(about = "Print what an instance wrote")]
    Logs(logs::LogsArgs),

    #[command(about = "Print the result an instance's program left")]
    Result {
        target: Selector,

        #[arg(
            long,
            help = "The attempt whose result to print; the last one by default"
        )]
        attempt: Option<AttemptId>,
    },

    #[command(
        about = "Run a command in a running sandbox, or attach to one that already runs there"
    )]
    Exec(exec::ExecArgs),

    #[command(
        about = "Copy files between this machine and a sandbox, as INSTANCE:/absolute/path on one side"
    )]
    Cp(copy::CopyArgs),

    #[command(
        about = "Work with the files of a running sandbox one at a time: stat, ls, cat, write, mkdir, rm, mv"
    )]
    Fs(files::FsArgs),

    #[command(about = "Forward a local port to a port in the guest until Ctrl-C")]
    Forward(forward::ForwardArgs),

    #[command(about = "Show and control the screen of a sandbox in your browser until Ctrl-C")]
    Screen(screen::ScreenArgs),

    #[command(
        subcommand,
        about = "Make, list, and end links that open a sandbox's screen, or its browser's DevTools, to whoever has them"
    )]
    Link(link::Command),

    #[command(about = "Start a stopped instance, or wake a sleeping one")]
    Start {
        #[arg(short = 'a', long, help = "Follow the output until the attempt ends")]
        attach: bool,

        #[command(flatten)]
        change: ChangeArgs,
    },

    #[command(
        about = "Change a sandbox that may already run: how long it lives, when it sleeps, its tags, and what it may reach"
    )]
    Set(Box<set::SetArgs>),

    #[command(about = "Stop an instance; its files stay")]
    Stop(ChangeArgs),

    #[command(
        about = "Put a running sandbox to sleep: it is captured in place and its VM stops; the next exec, attach, file operation, or connection to one of its ports wakes it"
    )]
    Sleep(ChangeArgs),

    #[command(about = "Cancel a run request that has not created its instance yet")]
    Cancel { request: RequestId },

    #[command(about = "Remove a stopped instance with its files")]
    Rm {
        #[command(flatten)]
        change: ChangeArgs,

        #[arg(long, help = "Stop it first if it runs")]
        force: bool,
    },

    #[command(
        about = "Move a sandbox to another worker, with its memory, its files, and its volumes. One that sleeps moves asleep. Where no other worker can restore its memory, a sandbox with volumes stops and starts afresh with them"
    )]
    Move(MoveArgs),

    #[command(about = "List the moves of sandboxes and workloads between workers")]
    Moves,
}

#[derive(Args)]
pub(crate) struct ChangeArgs {
    target: Selector,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Clone, Copy)]
pub(crate) enum Change {
    Start,

    Stop,

    Sleep,

    // Stops the instance first if it runs and the removal has force.
    Remove { force: bool },
}

impl Change {
    fn route(self, target: impl Display) -> String {
        match self {
            Self::Start => route::instance_start(target),
            Self::Stop => route::instance_stop(target),
            Self::Sleep => route::instance_sleep(target),
            Self::Remove { .. } => route::instance_remove(target),
        }
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Run(args) if args.local => local::run(*args, output).await,
        Command::Run(args) => create::run(*args, client, output).await,
        Command::Logs(args) => logs::run(args, client, output).await,
        Command::Result { target, attempt } => result(client, &target, attempt).await,
        Command::Exec(args) => exec::run(args, client, output).await,
        Command::Cp(args) => copy::run(args, client, output).await,
        Command::Fs(args) => files::run(args, client, output).await,
        Command::Forward(args) => forward::run(args, client, output).await,
        Command::Screen(args) => screen::run(args, client, output).await,
        Command::Link(command) => link::run(command, client, output).await,
        Command::Ps { tags } => list(client, tags, output).await,
        Command::Cancel { request } => cancel(client, request, output).await,
        Command::Inspect {
            target,
            credentials: true,
            ..
        } => credentials(client, &target, output).await,
        Command::Inspect {
            target,
            request,
            attempt,
            credentials: false,
        } => inspect(client, &target, request, attempt, output).await,
        Command::Attempts(args) => attempts(client, &args.target, output).await,
        Command::Start { attach, change } => start(client, change, attach, output).await,
        Command::Set(args) => set::run(*args, client, output).await,
        Command::Stop(args) => {
            show_change(client, args, Change::Stop, "stop", output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Sleep(args) => {
            show_change(client, args, Change::Sleep, "sleep", output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Rm { change, force } => {
            let remove = Change::Remove { force };
            show_change(client, change, remove, "instance removal", output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Move(args) => {
            let request = args.request("instance move", output);
            let record: Relocation = client
                .post(&route::instance_move(&args.target), &request)
                .await?;
            follow_move(client, record, args.wait, output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Moves => moves(client, output).await,
    }
}

async fn result(
    client: &Client,
    target: &Selector,
    attempt: Option<AttemptId>,
) -> Result<ExitCode> {
    let query = Query::new(route::instance_result(target)).with_some("attempt", attempt);
    let bytes = client.get_bytes(&query.into_path()).await?;
    output::stdout().lock().write_all(&bytes)?;
    Ok(ExitCode::SUCCESS)
}

async fn moves(client: &Client, output: Output) -> Result<ExitCode> {
    let records: Vec<Relocation> = client.get(route::RELOCATIONS).await?;
    let now = UnixMillis::now();
    let mut table = Table::new("ID\tNAME\tSTATE\tFROM\tTO\tRESTORED FROM");
    for record in &records {
        table.row(format_args!(
            "{}\t{}\t{}\t{}\t{}\t{}",
            record.id,
            record.name,
            relocation_state(&record.state),
            record.from,
            or_dash(record.node),
            restored_from(record, now),
        ));
    }

    output.table(&records, table)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn follow_move(
    client: &Client,
    record: Relocation,
    wait: WaitArgs,
    output: Output,
) -> Result<()> {
    let record = match wait.or(MOVE_TIMEOUT) {
        Some(timeout) => wait_moved(client, record, timeout).await?,
        None => record,
    };
    output.show(&record, |out| {
        writeln!(out, "{}\t{}", record.name, relocation_state(&record.state))
    })?;
    if let State::Failed { reason } = record.state {
        return Err(Error::conflict(reason));
    }
    Ok(())
}

async fn wait_moved(client: &Client, record: Relocation, timeout: Duration) -> Result<Relocation> {
    let path = route::relocation(record.id);
    wait::until_changed(
        client,
        timeout,
        async || {
            let record: Relocation = client.get(&path).await?;
            Ok(record.state.finished().then_some(record))
        },
        || {
            format!(
                "the move is still running; follow it with `capsid moves`, move {}",
                record.id
            )
        },
    )
    .await
}

// The save that a sandbox resumed from, or the backups a move restored lost
// volumes from, with how old each was when listed.
fn restored_from(record: &Relocation, now: UnixMillis) -> String {
    let age = |taken_at| now.duration_since(taken_at).as_secs();
    if let Some(taken_at) = record.saved_at {
        return format!("save ({}s old)", age(taken_at));
    }

    let restored: Vec<String> = record
        .volumes
        .iter()
        .filter_map(|volume| volume.restored.as_ref())
        .map(|restored| match restored.taken_at {
            Some(taken_at) => format!("{} ({}s old)", restored.backup, age(taken_at)),
            None => restored.backup.to_string(),
        })
        .collect();
    joined(restored)
}

fn relocation_state(state: &State) -> String {
    match state {
        State::Placing => "placing".into(),
        State::Preparing { node } => format!("preparing worker {node}"),
        State::Sleeping => "falling asleep".into(),
        State::Stopping => "stopping".into(),
        State::Copying => "copying".into(),
        State::Landing => "landing".into(),
        State::Returning { reason } => format!("returning: {reason}"),
        State::Moved => "moved".into(),
        State::Failed { reason } => format!("failed: {reason}"),
    }
}

async fn cancel(client: &Client, request: RequestId, output: Output) -> Result<ExitCode> {
    let intent = cancel_run(client, request).await?;
    output.line(&intent, request)?;
    Ok(ExitCode::SUCCESS)
}

// Takes a run request that still waits out of the queue.
pub(crate) async fn cancel_run(client: &Client, request: RequestId) -> Result<RunIntent> {
    let intent: RunIntent = client.post_empty(&route::run_cancel(request)).await?;
    if intent.state != RunState::Cancelled {
        return Err(Error::conflict("run request was not cancelled"));
    }
    Ok(intent)
}

async fn attempts(client: &Client, target: &Selector, output: Output) -> Result<ExitCode> {
    let history: Vec<Attempt> = client.get(&route::instance_attempts(target)).await?;
    let mut table = Table::new("ATTEMPT\tSTATE\tOUTCOME");
    for attempt in &history {
        table.row(format_args!(
            "{}\t{}\t{}",
            attempt.id,
            state_name(&attempt.observed),
            outcome(&attempt.observed)
        ));
    }

    output.table(&history, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn credentials(client: &Client, target: &Selector, output: Output) -> Result<ExitCode> {
    let credentials: Vec<Credential> = client.get(&route::instance_credentials(target)).await?;
    let mut table = Table::new("NAME\tISSUER\tUSER\tSTATE\tVALID UNTIL\tATTEMPT\tERROR");
    for credential in &credentials {
        table.row(format_args!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
            credential.binding,
            credential.issuer_name,
            credential.username,
            credential.state,
            or_dash(credential.expires_at),
            credential.attempt,
            or_dash(credential.error.as_ref())
        ));
    }

    output.table(&credentials, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn inspect(
    client: &Client,
    target: &Selector,
    request: bool,
    attempt: Option<AttemptId>,
    output: Output,
) -> Result<ExitCode> {
    if request {
        let id: RequestId = target.as_str().parse().map_err(|error| {
            Error::invalid("--request requires a run request UUID").with_source(error)
        })?;
        let result: RunResponse = client.get(&route::run(id)).await?;
        output.describe(&result)?;
    } else if let Some(attempt) = attempt {
        let record: Attempt = client
            .get(&route::instance_attempt(target, attempt))
            .await?;
        output.describe(&record)?;
    } else {
        let instance: Instance = client.get(&route::instance(target)).await?;
        output.describe(&instance)?;
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, tags: Vec<(String, String)>, output: Output) -> Result<ExitCode> {
    let query = tags
        .into_iter()
        .fold(Query::new(route::INSTANCES), |query, (key, value)| {
            query.with("tag", format_args!("{key}={value}"))
        });
    let mut instances: Vec<Instance> = client.list(&query.into_path()).await?;
    instances.sort_by(|one, other| one.spec.name.cmp(&other.spec.name));
    let mut table = Table::listing(client, "NAME\tSTATE\tRUNTIME\tPORTS\tID\tATTEMPT").await?;
    for instance in &instances {
        table.project_row(
            instance.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}",
                instance.spec.name,
                instance_state_name(instance),
                instance.spec.runtime,
                ports(instance),
                instance.id,
                instance.attempt
            ),
        );
    }

    output.table(&instances, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn start(
    client: &Client,
    args: ChangeArgs,
    attach: bool,
    output: Output,
) -> Result<ExitCode> {
    if attach && output.json {
        return Err(Error::invalid(
            "--attach prints the application's output, not JSON",
        ));
    }

    let request_id = args.request.announce("start", output);
    let operation = request_change(client, args.target, Change::Start, request_id, None).await?;
    let operation = wait_operation_for(client, operation, args.timeout.chosen(), output).await?;
    if attach {
        return logs::follow(
            client,
            operation.instance,
            logs::Follow {
                offset: 0,
                serial: false,
                stop_on_interrupt: true,
                attempt: operation.attempt,
                sink: Sink::Streams,
                output,
            },
        )
        .await;
    }

    if output.json {
        output.describe(&operation)?;
    } else {
        let instance: Instance = client.get(&route::instance(operation.instance)).await?;
        writeln!(output::stdout(), "{}", instance.spec.name)?;
    }
    Ok(ExitCode::SUCCESS)
}

// Makes the change `args` ask for, which `what` names, and prints it.
async fn show_change(
    client: &Client,
    args: ChangeArgs,
    change: Change,
    what: &str,
    output: Output,
) -> Result<()> {
    let request_id = args.request.announce(what, output);
    let operation = request_change(client, &args.target, change, request_id, None).await?;
    let operation = wait_operation_for(client, operation, args.timeout.chosen(), output).await?;
    output.line(&operation, &args.target)?;
    Ok(())
}

// `target` is a selector, an instance ID, or a name.
pub(crate) async fn change(
    client: &Client,
    target: impl Display,
    change: Change,
    request_id: RequestId,
    expected_attempt: Option<AttemptId>,
    output: Output,
) -> Result<Operation> {
    let operation = request_change(client, target, change, request_id, expected_attempt).await?;
    wait_operation(client, operation, output).await
}

pub(crate) async fn request_change(
    client: &Client,
    target: impl Display,
    change: Change,
    request_id: RequestId,
    expected_attempt: Option<AttemptId>,
) -> Result<Operation> {
    let route = change.route(target);
    Ok(match change {
        Change::Remove { force } => {
            let request = RemoveRequest {
                request_id,
                expected_attempt,
                force,
            };
            client.post(&route, &request).await?
        }
        Change::Start | Change::Stop | Change::Sleep => {
            let request = InstanceRequest {
                request_id,
                expected_attempt,
            };
            client.post(&route, &request).await?
        }
    })
}

fn operation_timeout(operation: &Operation) -> Duration {
    match operation.action {
        OperationKind::Create | OperationKind::Start => LAUNCH_TIMEOUT,
        OperationKind::Stop | OperationKind::Remove => OPERATION_TIMEOUT,
    }
}

pub(crate) async fn wait_operation(
    client: &Client,
    operation: Operation,
    output: Output,
) -> Result<Operation> {
    wait_operation_for(client, operation, None, output).await
}

// Without a `timeout`, a launch has as long as its worker takes for the files it
// starts from. Progress goes to stderr, except under --json.
pub(crate) async fn wait_operation_for(
    client: &Client,
    operation: Operation,
    timeout: Option<Duration>,
    output: Output,
) -> Result<Operation> {
    let (id, instance) = (operation.id, operation.instance);
    let limit = timeout.unwrap_or_else(|| operation_timeout(&operation));
    let mut observed = wait::Observed::new(client, route::operation(id), operation);
    let mut previous = None;
    let mut changes = wait::Changes::create(client, limit).await?;
    loop {
        match look_at(client, observed.next().await?).await? {
            Look::Done(operation) => {
                if operation.action == OperationKind::Create {
                    output.progress(format_args!("instance {instance}: creation complete"));
                }
                return Ok(operation);
            }
            Look::Launching(state) => {
                if timeout.is_none() && state.awaits_files() {
                    changes.start_over();
                }

                let status = state.to_string();
                if previous.as_ref() != Some(&status) {
                    output.progress(format_args!("instance {instance}: {status}"));
                    previous = Some(status);
                }
            }
            Look::Stopping => {}
        }

        if !changes.next().await? {
            return Err(Error::timed_out(format!(
                "operation {id} remains pending; inspect the instance before retrying"
            )));
        }
    }
}

fn launches(operation: &Operation) -> bool {
    matches!(
        operation.action,
        OperationKind::Create | OperationKind::Start
    )
}

pub(crate) async fn operation_progress(
    client: &Client,
    operation: Operation,
) -> Result<Progress<Operation>> {
    Ok(match look_at(client, operation).await? {
        Look::Done(operation) => Progress::Done(operation),
        Look::Launching(state) => Progress::Pending(state.to_string()),
        Look::Stopping => Progress::Pending("waiting for the instance to stop".into()),
    })
}

// How far an operation is that hasn't failed.
enum Look {
    Done(Operation),

    // With the state of its instance.
    Launching(ObservedState),

    Stopping,
}

async fn look_at(client: &Client, operation: Operation) -> Result<Look> {
    match &operation.state {
        OperationState::Complete => Ok(Look::Done(operation)),
        OperationState::Failed { reason, category } if launches(&operation) => {
            Err(launch_failure(client, &operation, reason, *category).await)
        }
        OperationState::Failed { reason, category } => Err(Error::failure(
            category.unwrap_or(Category::Internal),
            reason.clone(),
        )),
        OperationState::Pending if launches(&operation) => {
            let instance: Instance = client.get(&route::instance(operation.instance)).await?;
            match instance.observed {
                ObservedState::Unknown { reason } => Err(Error::internal(format!(
                    "whether the instance started is unknown: {reason}; inspect instance {} before retrying the original request",
                    operation.instance
                ))),
                observed => Ok(Look::Launching(observed)),
            }
        }
        OperationState::Pending => Ok(Look::Stopping),
    }
}

// The attempt record names the startup stage that failed, which the operation
// itself does not carry.
async fn launch_failure(
    client: &Client,
    operation: &Operation,
    reason: &str,
    category: Option<Category>,
) -> Error {
    if let Some(attempt) = operation.attempt {
        let path = route::instance_attempt(operation.instance, attempt);
        if let Ok(record) = client.get::<Attempt>(&path).await
            && let ObservedState::Failed {
                stage,
                reason,
                category: observed,
            } = record.observed
        {
            return startup_error(stage, &reason, observed.or(category));
        }
    }
    Error::failure(
        category.unwrap_or(Category::Internal),
        format!("instance launch failed: {reason}"),
    )
}

pub(crate) fn report_pending(instance: &Instance, previous: &mut Option<String>, output: Output) {
    if matches!(instance.observed, ObservedState::Pending { .. }) {
        let message = format!(
            "instance {} attempt {} operation {}: {}",
            instance.id, instance.attempt, instance.operation, instance.observed
        );
        if previous.as_ref() != Some(&message) {
            output.progress(&message);
            *previous = Some(message);
        }
    }
}

fn startup_failure(stage: StartupStage, reason: &str) -> String {
    match stage {
        StartupStage::Application => format!("application launch failed: {reason}"),
        StartupStage::Boot => format!("guest boot failed: {reason}"),
        _ => format!("instance launch failed at {}: {reason}", stage.describe()),
    }
}

fn startup_error(stage: StartupStage, reason: &str, category: Option<Category>) -> Error {
    Error::failure(
        category.unwrap_or(Category::Internal),
        startup_failure(stage, reason),
    )
}

fn outcome(observed: &ObservedState) -> String {
    match observed {
        ObservedState::Stopped {
            outcome: Some(outcome),
        } => outcome.to_string(),
        ObservedState::Failed { stage, reason, .. } => startup_failure(*stage, reason),
        ObservedState::Unknown { reason } => format!("execution outcome unknown: {reason}"),
        ObservedState::Interrupted { .. } => observed.to_string(),
        _ => String::new(),
    }
}

fn ports(instance: &Instance) -> String {
    if !matches!(instance.observed, ObservedState::Running { .. }) {
        return String::new();
    }

    instance
        .spec
        .published_ports
        .iter()
        .map(|port| {
            format!(
                "{}:{}->{}/tcp",
                port.bind_address, port.host_port, port.guest_port
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

// A listing tells a starting instance and a ready one from the rest.
fn instance_state_name(instance: &Instance) -> &'static str {
    if instance.asleep() {
        "sleeping"
    } else if instance.stalled_since.is_some() {
        "stalled"
    } else {
        state_name(&instance.observed)
    }
}

fn state_name(state: &ObservedState) -> &'static str {
    match state {
        ObservedState::Pending { .. } => "starting",
        ObservedState::Running {
            application_ready: true,
            ..
        } => "ready",
        state => state.kind().as_str(),
    }
}
