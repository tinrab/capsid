mod copy;
mod create;
pub(crate) mod exec;
mod forward;
mod local;
mod logs;
mod terminal;

use std::{io::Write, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    Attempt, AttemptId, Instance, Isolation, NodeId, ObservedState, Operation, OperationKind,
    OperationState, RequestId, StartupStage,
    api::{InstanceRequest, route},
    issuer::Credential,
    relocation::{MoveRequest, Relocation, State, VolumeMove},
    run::{RunIntent, RunResponse, State as RunState},
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
    project::{self, ProjectNames},
    wait,
};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(45);

const MOVE_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Subcommand)]
pub(crate) enum Command {
    Run(Box<create::RunArgs>),

    Ps,

    Inspect {
        target: String,

        #[arg(long, conflicts_with = "request")]
        attempt: Option<AttemptId>,

        #[arg(long)]
        request: bool,

        // The database users issuers made for the instance's attempts.
        #[arg(long, conflicts_with_all = ["request", "attempt"])]
        credentials: bool,
    },

    Attempts(TargetArgs),

    Logs(logs::LogsArgs),

    Result {
        target: String,

        #[arg(long)]
        attempt: Option<AttemptId>,
    },

    Exec(exec::ExecArgs),

    Cp(copy::CopyArgs),

    Forward(forward::ForwardArgs),

    Start {
        target: String,

        #[arg(short = 'a', long)]
        attach: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Stop {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    Cancel {
        request: RequestId,
    },

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Moves a running standalone sandbox to another worker: it pauses into
    // a checkpoint and a replacement with the same name restores it there.
    // A sandbox that mounts volumes stops instead, its volumes move, and the
    // replacement starts cold.
    Move {
        target: String,

        #[arg(long)]
        node: Option<NodeId>,

        #[arg(short = 'd', long)]
        detach: bool,

        // Moves a replica even when its workload's disruption budget does
        // not allow taking it down.
        #[arg(long)]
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

    Remove,
}

impl Change {
    fn route(self, target: &str) -> String {
        match self {
            Self::Start => route::instance_start(target),
            Self::Stop => route::instance_stop(target),
            Self::Remove => route::instance_remove(target),
        }
    }
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Run(args) if args.local => return local::run(*args, json).await,
        Command::Run(args) => return create::run(*args, client, json).await,
        Command::Logs(args) => return logs::run(args, client).await,
        Command::Result { target, attempt } => {
            let mut path = route::instance_result(route::selector(&target)?);
            if let Some(attempt) = attempt {
                path = format!("{path}?attempt={attempt}");
            }

            let bytes = client.get_bytes(&path).await?;
            output::stdout().lock().write_all(&bytes)?;
        }
        Command::Exec(args) => return exec::run(args, client, json).await,
        Command::Cp(args) => copy::run(args, client, json).await?,
        Command::Forward(args) => forward::run(args, client).await?,
        Command::Ps => list(client, json).await?,
        Command::Cancel { request } => cancel(client, request, json).await?,
        Command::Inspect {
            target,
            credentials: true,
            ..
        } => credentials(client, target, json).await?,
        Command::Inspect {
            target,
            request,
            attempt,
            credentials: false,
        } => inspect(client, target, request, attempt, json).await?,
        Command::Attempts(args) => attempts(client, args, json).await?,
        Command::Start {
            target,
            attach,
            request,
        } => return start(client, &target, attach, request, json).await,
        Command::Stop { target, request } => {
            let request_id = request.announce("stop", json);
            change(client, &target, Change::Stop, request_id, None, json).await?;
        }
        Command::Rm { target, request } => {
            let request_id = request.announce("removal", json);
            change(client, &target, Change::Remove, request_id, None, json).await?;
        }
        Command::Move {
            target,
            node,
            detach,
            force,
            request,
        } => {
            let request = MoveRequest {
                request_id: request.announce("move", json),
                node,
                force,
            };
            let path = route::instance_move(route::selector(&target)?);
            let record: Relocation = client.post(&path, &request).await?;
            follow_move(client, record, detach, json).await?;
        }
        Command::Moves => {
            let records: Vec<Relocation> = client.get(route::RELOCATIONS).await?;
            output::show(json, &records, |out| {
                writeln!(out, "ID\tNAME\tSTATE\tREPLACEMENT\tRESTORED_FROM")?;
                for record in &records {
                    writeln!(
                        out,
                        "{}\t{}\t{}\t{}\t{}",
                        record.id,
                        record.name,
                        relocation_state(&record.state),
                        record
                            .replacement
                            .map_or_else(|| "-".to_owned(), |id| id.to_string()),
                        restored_from(&record.volumes, UnixMillis::now()),
                    )?;
                }
                Ok(())
            })?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn follow_move(
    client: &Client,
    record: Relocation,
    detach: bool,
    json: bool,
) -> Result<()> {
    let record = if detach {
        record
    } else {
        wait_moved(client, record).await?
    };
    output::show(json, &record, |out| {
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
    wait::until(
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
                now.as_ms().saturating_sub(taken_at.as_ms()) / 1000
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

async fn cancel(client: &Client, request: RequestId, json: bool) -> Result<()> {
    let path = route::run_cancel(request);
    let intent: RunIntent = client.post(&path, &()).await?;
    if intent.state != RunState::Cancelled {
        return Err(Error::conflict("run request was not cancelled"));
    }

    output::show(json, &intent, |out| writeln!(out, "{request}"))?;
    Ok(())
}

async fn attempts(client: &Client, args: TargetArgs, json: bool) -> Result<()> {
    let history: Vec<Attempt> = client
        .get(&route::instance_attempts(route::selector(&args.target)?))
        .await?;
    output::show(json, &history, |out| {
        writeln!(out, "ATTEMPT\tSTATE\tOUTCOME")?;
        for attempt in &history {
            writeln!(
                out,
                "{}\t{}\t{}",
                attempt.id,
                state_name(&attempt.observed),
                outcome(&attempt.observed)
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

async fn credentials(client: &Client, target: String, json: bool) -> Result<()> {
    let path = route::instance_credentials(route::selector(&target)?);
    let credentials: Vec<Credential> = client.get(&path).await?;
    output::show(json, &credentials, |out| {
        writeln!(
            out,
            "NAME\tISSUER\tUSER\tSTATE\tVALID UNTIL\tATTEMPT\tERROR"
        )?;
        for credential in &credentials {
            writeln!(
                out,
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
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

async fn inspect(
    client: &Client,
    target: String,
    request: bool,
    attempt: Option<AttemptId>,
    json: bool,
) -> Result<()> {
    if request {
        let id: RequestId = target
            .parse()
            .map_err(|_| Error::invalid("--request requires a run request UUID"))?;
        let result: RunResponse = client.get(&route::run(id)).await?;
        output::describe(json, &result)?;
    } else if let Some(attempt) = attempt {
        let path = route::instance_attempt(route::selector(&target)?, attempt);
        let record: Attempt = client.get(&path).await?;
        output::describe(json, &record)?;
    } else {
        let instance: Instance = client.get(&path(&target)?).await?;
        output::describe(json, &instance)?;
    }
    Ok(())
}

async fn list(client: &Client, json: bool) -> Result<()> {
    let instances: Vec<Instance> = client.get(route::INSTANCES).await?;
    let projects = project::column(client).await?;
    let projects = projects.as_ref();
    output::show(json, &instances, |out| {
        writeln!(
            out,
            "{}NAME\tSTATE\tRUNTIME\tPORTS\tINSTANCE\tATTEMPT",
            ProjectNames::header(projects)
        )?;
        for instance in &instances {
            writeln!(
                out,
                "{}{}\t{}\t{}\t{}\t{}\t{}",
                ProjectNames::cell(projects, instance.project),
                instance.spec.name,
                state_name(&instance.observed),
                runtime_name(instance),
                ports(instance),
                instance.id,
                instance.attempt
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

async fn start(
    client: &Client,
    target: &str,
    attach: bool,
    request: RequestArgs,
    json: bool,
) -> Result<ExitCode> {
    if attach && json {
        return Err(Error::invalid(
            "--attach prints the application's output, not JSON",
        ));
    }

    let request_id = request.announce("start", json);
    let operation = change(client, target, Change::Start, request_id, None, json).await?;
    if attach {
        return logs::follow(
            client,
            &operation.instance.to_string(),
            logs::Follow {
                offset: 0,
                serial: false,
                stop_on_interrupt: true,
                attempt: operation.attempt,
                json,
            },
        )
        .await;
    }

    if json {
        output::describe(json, &operation)?;
    } else {
        let instance: Instance = client.get(&route::instance(operation.instance)).await?;
        writeln!(output::stdout(), "{}", instance.spec.name)?;
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn path(target: &str) -> Result<String> {
    Ok(route::instance(route::selector(target)?))
}

pub(crate) async fn change(
    client: &Client,
    target: &str,
    change: Change,
    request_id: RequestId,
    expected_attempt: Option<AttemptId>,
    json: bool,
) -> Result<Operation> {
    let path = change.route(route::selector(target)?);
    let request = InstanceRequest {
        request_id,
        expected_attempt,
    };
    let operation: Operation = client.post(&path, &request).await?;
    wait_operation(client, operation, json).await
}

pub(crate) async fn wait_operation(
    client: &Client,
    operation: Operation,
    json: bool,
) -> Result<Operation> {
    wait_operation_for(client, operation, OPERATION_TIMEOUT, json).await
}

// Progress goes to stderr, except under --json.
pub(crate) async fn wait_operation_for(
    client: &Client,
    operation: Operation,
    timeout: Duration,
    json: bool,
) -> Result<Operation> {
    let id = operation.id;
    let path = route::operation(id);
    let mut observed = wait::Observed::new(client, path, operation);
    let mut previous = None;
    wait::until(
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

                if !json {
                    report_pending(&instance, &mut previous);
                }
            }

            match &operation.state {
                OperationState::Complete => {
                    if operation.action == OperationKind::Create && !json {
                        eprintln!("instance {}: creation complete", operation.instance);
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

fn runtime_name(instance: &Instance) -> String {
    match instance.spec.isolation {
        Isolation::Standard => instance.spec.runtime.to_string(),
        isolation => format!("{}+{isolation}", instance.spec.runtime),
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

fn state_name(state: &ObservedState) -> &'static str {
    match state {
        ObservedState::Pending { .. } => "starting",
        ObservedState::Running {
            application_ready: true,
            ..
        } => "ready",
        ObservedState::Running { .. } => "running",
        ObservedState::Stopped { .. } => "stopped",
        ObservedState::Failed { .. } => "failed",
        ObservedState::Unknown { .. } => "unknown",
        ObservedState::Deleting => "deleting",
        ObservedState::Removed => "removed",
    }
}
