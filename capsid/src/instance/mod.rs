mod copy;
pub(crate) mod create;
pub(crate) mod exec;
pub(crate) mod files;
pub(crate) mod forward;
mod group_logs;
pub(crate) mod local;
mod logs;
mod terminal;

use std::{fmt::Display, io::Write, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    Attempt, AttemptId, Instance, NodeId, ObservedState, Operation, OperationKind, OperationState,
    RequestId, Selector, StartupStage,
    api::{InstanceRequest, route},
    issuer::Credential,
    relocation::{MoveRequest, Relocation, State, VolumeMove},
    run::{RunIntent, RunResponse, State as RunState},
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{self, Output, Table},
    wait,
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(45);

// A worker copies the image before the instance boots.
const LAUNCH_TIMEOUT: Duration = Duration::from_secs(300);

const MOVE_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Subcommand)]
pub(crate) enum Command {
    Run(Box<create::RunArgs>),

    Ps,

    Inspect {
        target: Selector,

        #[arg(long, conflicts_with = "request")]
        attempt: Option<AttemptId>,

        #[arg(long)]
        request: bool,

        #[arg(
            long,
            conflicts_with_all = ["request", "attempt"],
            help = "The database users issuers made for the instance's attempts"
        )]
        credentials: bool,
    },

    Attempts(TargetArgs),

    Logs(logs::LogsArgs),

    Result {
        target: Selector,

        #[arg(long)]
        attempt: Option<AttemptId>,
    },

    Exec(exec::ExecArgs),

    Cp(copy::CopyArgs),

    #[command(
        about = "Work with the files of a running sandbox one at a time: stat, ls, cat, write, mkdir, rm, mv"
    )]
    Fs(files::FsArgs),

    Forward(forward::ForwardArgs),

    Start {
        target: Selector,

        #[arg(short = 'a', long)]
        attach: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Stop {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Put a running sandbox to sleep: it is captured in place and its VM stops; the next exec, attach, file operation, or connection to one of its ports wakes it"
    )]
    Sleep {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    Cancel {
        request: RequestId,
    },

    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Move a running standalone sandbox to another worker: it pauses into a checkpoint and a replacement with the same name restores it there. A sandbox that mounts volumes stops instead, its volumes move, and the replacement starts cold"
    )]
    Move {
        target: Selector,

        #[arg(long)]
        node: Option<NodeId>,

        #[arg(short = 'd', long)]
        detach: bool,

        #[arg(
            long,
            help = "Move a replica even when its workload's disruption budget does not allow taking it down"
        )]
        force: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Moves,
}

#[derive(Clone, Copy)]
pub(crate) enum Change {
    Start,

    Stop,

    Sleep,

    Remove,
}

impl Change {
    fn route(self, target: impl Display) -> String {
        match self {
            Self::Start => route::instance_start(target),
            Self::Stop => route::instance_stop(target),
            Self::Sleep => route::instance_sleep(target),
            Self::Remove => route::instance_remove(target),
        }
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Run(args) if args.local => local::run(*args, output).await,
        Command::Run(args) => create::run(*args, client, output).await,
        Command::Logs(args) => logs::run(args, client).await,
        Command::Result { target, attempt } => result(client, &target, attempt).await,
        Command::Exec(args) => exec::run(args, client, output).await,
        Command::Cp(args) => copy::run(args, client, output).await,
        Command::Fs(args) => files::run(args, client, output).await,
        Command::Forward(args) => forward::run(args, client).await,
        Command::Ps => list(client, output).await,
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
        Command::Start {
            target,
            attach,
            request,
        } => start(client, &target, attach, request, output).await,
        Command::Stop { target, request } => {
            let request_id = request.announce("stop", output);
            change(client, &target, Change::Stop, request_id, None, output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Sleep { target, request } => {
            let request_id = request.announce("sleep", output);
            change(client, &target, Change::Sleep, request_id, None, output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Rm { target, request } => {
            let request_id = request.announce("removal", output);
            change(client, &target, Change::Remove, request_id, None, output).await?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Move {
            target,
            node,
            detach,
            force,
            request,
        } => {
            let request = MoveRequest {
                request_id: request.announce("move", output),
                node,
                force,
            };
            let record: Relocation = client
                .post(&route::instance_move(&target), &request)
                .await?;
            follow_move(client, record, detach, output).await?;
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
    let mut path = route::instance_result(target);
    if let Some(attempt) = attempt {
        path = format!("{path}?attempt={attempt}");
    }

    let bytes = client.get_bytes(&path).await?;
    output::stdout().lock().write_all(&bytes)?;
    Ok(ExitCode::SUCCESS)
}

async fn moves(client: &Client, output: Output) -> Result<ExitCode> {
    let records: Vec<Relocation> = client.get(route::RELOCATIONS).await?;
    let now = UnixMillis::now();
    let mut table = Table::new("ID\tNAME\tSTATE\tREPLACEMENT\tRESTORED_FROM");
    for record in &records {
        table.row(format_args!(
            "{}\t{}\t{}\t{}\t{}",
            record.id,
            record.name,
            relocation_state(&record.state),
            record
                .replacement
                .map_or_else(|| "-".to_owned(), |id| id.to_string()),
            restored_from(&record.volumes, now),
        ));
    }

    output.table(&records, table)?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn follow_move(
    client: &Client,
    record: Relocation,
    detach: bool,
    output: Output,
) -> Result<()> {
    let record = if detach {
        record
    } else {
        wait_moved(client, record).await?
    };
    output.show(&record, |out| {
        writeln!(out, "{}\t{}", record.name, relocation_state(&record.state))
    })?;
    if let State::Failed { reason } = record.state {
        return Err(Error::conflict(reason));
    }
    Ok(())
}

// A move checkpoints the sandbox, or stops it and moves its volumes, copies
// the data through the controllers, and starts it on the target worker.
async fn wait_moved(client: &Client, record: Relocation) -> Result<Relocation> {
    let path = route::relocation(record.id);
    wait::until_changed(
        client,
        MOVE_TIMEOUT,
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

// The backups a move restored lost volumes from, with how old each was when
// listed.
fn restored_from(volumes: &[VolumeMove], now: UnixMillis) -> String {
    let restored: Vec<String> = volumes
        .iter()
        .filter_map(|volume| volume.restored.as_ref())
        .map(|restored| match restored.taken_at {
            Some(taken_at) => format!(
                "{} ({}s old)",
                restored.backup,
                now.duration_since(taken_at).as_secs()
            ),
            None => restored.backup.to_string(),
        })
        .collect();
    if restored.is_empty() {
        "-".to_owned()
    } else {
        restored.join(",")
    }
}

fn relocation_state(state: &State) -> String {
    match state {
        State::Checkpointing => "checkpointing".into(),
        State::Stopping => "stopping".into(),
        State::MovingVolumes => "moving volumes".into(),
        State::Starting => "starting".into(),
        State::Restoring => "restoring".into(),
        State::Reverting { reason } => format!("reverting: {reason}"),
        State::Removing => "removing".into(),
        State::Moved => "moved".into(),
        State::Failed { reason } => format!("failed: {reason}"),
    }
}

async fn cancel(client: &Client, request: RequestId, output: Output) -> Result<ExitCode> {
    let intent: RunIntent = client.post_empty(&route::run_cancel(request)).await?;
    if intent.state != RunState::Cancelled {
        return Err(Error::conflict("run request was not cancelled"));
    }

    output.show(&intent, |out| writeln!(out, "{request}"))?;
    Ok(ExitCode::SUCCESS)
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
            credential
                .valid_until
                .map_or_else(|| "-".to_owned(), |at| at.to_string()),
            credential.attempt,
            credential.error.as_deref().unwrap_or("-")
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
        let id: RequestId = target
            .as_str()
            .parse()
            .map_err(|_| Error::invalid("--request requires a run request UUID"))?;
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

async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let mut instances: Vec<Instance> = client.list(route::INSTANCES).await?;
    instances.sort_by(|one, other| one.spec.name.cmp(&other.spec.name));
    let mut table =
        Table::listing(client, "NAME\tSTATE\tRUNTIME\tPORTS\tINSTANCE\tATTEMPT").await?;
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
    target: &Selector,
    attach: bool,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    if attach && output.json {
        return Err(Error::invalid(
            "--attach prints the application's output, not JSON",
        ));
    }

    let request_id = request.announce("start", output);
    let operation = change(client, target, Change::Start, request_id, None, output).await?;
    if attach {
        return logs::follow(
            client,
            operation.instance,
            logs::Follow {
                offset: 0,
                serial: false,
                stop_on_interrupt: true,
                attempt: operation.attempt,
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

// `target` is a selector, an instance ID, or a name.
pub(crate) async fn change(
    client: &Client,
    target: impl Display,
    change: Change,
    request_id: RequestId,
    expected_attempt: Option<AttemptId>,
    output: Output,
) -> Result<Operation> {
    let path = change.route(target);
    let request = InstanceRequest {
        request_id,
        expected_attempt,
    };
    let operation: Operation = client.post(&path, &request).await?;
    wait_operation(client, operation, output).await
}

pub(crate) async fn wait_operation(
    client: &Client,
    operation: Operation,
    output: Output,
) -> Result<Operation> {
    let timeout = match operation.action {
        OperationKind::Create | OperationKind::Start => LAUNCH_TIMEOUT,
        OperationKind::Stop | OperationKind::Remove => OPERATION_TIMEOUT,
    };

    wait_operation_for(client, operation, timeout, output).await
}

// Progress goes to stderr, except under --json.
pub(crate) async fn wait_operation_for(
    client: &Client,
    operation: Operation,
    timeout: Duration,
    output: Output,
) -> Result<Operation> {
    let id = operation.id;
    let path = route::operation(id);
    let mut observed = wait::Observed::new(client, path, operation);
    let mut previous = None;
    wait::until_changed(
        client,
        timeout,
        async || {
            let operation: Operation = observed.next().await?;
            let launching = matches!(
                operation.action,
                OperationKind::Create | OperationKind::Start
            );
            if launching && operation.state == OperationState::Pending {
                let instance: Instance = client
                    .get(&route::instance(operation.instance))
                    .await?;
                if let ObservedState::Unknown { reason } = &instance.observed {
                    let action = if operation.action == OperationKind::Start {
                        "start"
                    } else {
                        "creation"
                    };
                    return Err(Error::internal(format!(
                        "{action} outcome is unknown: {reason}; inspect instance {} before retrying the original request",
                        operation.instance
                    )));
                }

                if !output.json {
                    report_pending(&instance, &mut previous);
                }
            }

            match &operation.state {
                OperationState::Complete => {
                    if operation.action == OperationKind::Create {
                        output.progress(format_args!(
                            "instance {}: creation complete",
                            operation.instance
                        ));
                    }
                    Ok(Some(operation))
                }
                OperationState::Failed { reason, category } if launching => {
                    Err(launch_failure(client, &operation, reason, *category).await)
                }
                OperationState::Failed { reason, category } => Err(Error::failure(
                    category.unwrap_or(Category::Internal),
                    reason.clone(),
                )),
                OperationState::Pending => Ok(None),
            }
        },
        || format!("operation {id} remains pending; inspect the instance before retrying"),
    )
    .await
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

pub(crate) fn report_pending(instance: &Instance, previous: &mut Option<String>) {
    if matches!(instance.observed, ObservedState::Pending { .. }) {
        let message = format!(
            "instance {} attempt {} operation {}: {}",
            instance.id, instance.attempt, instance.operation, instance.observed
        );
        if previous.as_ref() != Some(&message) {
            eprintln!("{message}");
            *previous = Some(message);
        }
    }
}

fn startup_failure(stage: StartupStage, reason: &str) -> String {
    match stage {
        StartupStage::Application => format!("application launch failed: {reason}"),
        StartupStage::Boot => format!("guest boot failed: {reason}"),
        _ => format!("instance launch failed at {stage}: {reason}"),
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
