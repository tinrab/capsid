mod autoscale;
mod display;
pub(crate) mod follow;

use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    JobRunId, Name, NodeId, RequestId, RevisionId, Selector,
    api::route,
    job::{RetryRequest, Run as JobRun},
    relocation::{MoveRequest, Relocation},
    workload::{
        ActionRequest, ActionStarted, DeployPlan, DeployRequest, Expectation, Inspection,
        MAX_REPLICAS, PlanRequest, PromoteRequest, RemoveRequest, RevisionInspection,
        RollbackRequest, ScaleRequest, Spec, State, TrafficRequest, UpdateState, Workload,
    },
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs},
    definition::read_definition,
    egress,
    instance::{self, exec},
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Deploy(DeployArgs),

    #[command(subcommand)]
    Workload(WorkloadCommand),

    Scale(ScaleArgs),
}

#[derive(Args)]
pub(crate) struct DeployArgs {
    file: PathBuf,

    #[arg(long)]
    egress_policy: Option<String>,

    #[arg(short = 'd', long)]
    detach: bool,

    #[arg(
        long,
        conflicts_with_all = ["detach", "expect"],
        help = "Show what the deploy would change, and where each replica would go, without deploying"
    )]
    plan: bool,

    #[arg(
        long,
        value_parser = parse_expectation,
        help = "`new`, or the generation a plan printed: the deploy fails if the workload changed since"
    )]
    expect: Option<Expectation>,

    #[command(flatten)]
    request: RequestArgs,
}

fn parse_expectation(value: &str) -> Result<Expectation> {
    if value == "new" {
        return Ok(Expectation::New);
    }

    value
        .parse()
        .map(|generation| Expectation::Generation { generation })
        .map_err(|_| Error::invalid("expected `new` or a workload generation"))
}

#[derive(Args)]
pub(crate) struct ScaleArgs {
    target: Selector,

    #[arg(long)]
    replicas: u16,

    #[arg(short = 'd', long)]
    detach: bool,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum WorkloadCommand {
    #[command(subcommand)]
    Autoscale(autoscale::Command),

    Runs(TargetArgs),

    Wait {
        target: Selector,

        #[arg(long)]
        run: Option<JobRunId>,
    },

    Retry {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long)]
        allow_unknown: bool,

        #[arg(long, short = 'd')]
        detach: bool,
    },

    Ls,

    Inspect(TargetArgs),

    Revisions(TargetArgs),

    #[command(
        about = "Move a single-replica service with volumes to another worker: the replica stops, its volumes move, and a revision that names them starts the service there"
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

    Rollback {
        target: Selector,

        revision: RevisionId,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long, short = 'd')]
        detach: bool,
    },

    #[command(about = "Continue an update that paused after its canaries")]
    Promote {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long, short = 'd')]
        detach: bool,
    },

    #[command(
        about = "Set the percentage of traffic the canaries take while the update waits for promotion"
    )]
    Traffic {
        target: Selector,

        #[arg(value_parser = clap::value_parser!(u8).range(1..=99))]
        percent: u8,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Run one of the actions the workload's manifest declares")]
    Action {
        target: Selector,

        action: Name,

        #[arg(
            long,
            conflicts_with = "all",
            help = "The replica to run in; the lowest ready one when neither is given"
        )]
        replica: Option<u16>,

        #[arg(
            long,
            conflicts_with = "request_id",
            help = "Run in every replica with an instance, one after another, each with its own request"
        )]
        all: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: Selector,

        #[arg(
            long,
            help = "Also remove the volumes a stateful workload's replicas own"
        )]
        volumes: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy(args) => deploy(client, args, output).await,
        Command::Scale(args) => scale(client, args, output).await,
        Command::Workload(command) => workload(client, command, output).await,
    }
}

async fn deploy(client: &Client, args: DeployArgs, output: Output) -> Result<ExitCode> {
    let mut spec: Spec = read_definition(&args.file)?;
    if let Some(selector) = args.egress_policy {
        spec.template.launch.egress = egress::selection(client, &selector).await?;
    }

    if args.plan {
        let plan: DeployPlan = client
            .post(route::WORKLOAD_PLANS, &PlanRequest { spec })
            .await?;
        display::plan(&plan, &args.file, output)?;
        return Ok(ExitCode::SUCCESS);
    }

    let request = DeployRequest {
        request_id: args.request.announce("deploy", output),
        spec,
        expect: args.expect,
    };
    let inspection: Inspection = client.post(route::WORKLOADS, &request).await?;
    if inspection.job_submission.is_some() {
        return follow::submission(client, inspection, args.detach, output).await;
    }

    settle(client, inspection, args.detach, output).await
}

async fn scale(client: &Client, args: ScaleArgs, output: Output) -> Result<ExitCode> {
    if args.replicas > MAX_REPLICAS {
        return Err(Error::invalid(format!(
            "service replicas must be 0..{MAX_REPLICAS}"
        )));
    }

    let request = ScaleRequest {
        request_id: args.request.announce("scale", output),
        replicas: args.replicas,
    };
    let path = route::workload_scale(&args.target);
    let inspection: Inspection = client.post(&path, &request).await?;
    settle(client, inspection, args.detach, output).await
}

async fn settle(
    client: &Client,
    inspection: Inspection,
    detach: bool,
    output: Output,
) -> Result<ExitCode> {
    let inspection = if detach {
        inspection
    } else {
        follow::service(client, inspection).await?
    };
    display::workload(&inspection, output)?;
    let workload = &inspection.workload;
    if let Some(status) = &workload.update_status
        && status.state == UpdateState::Paused
    {
        let name = &workload.name;
        let revision = workload
            .healthy
            .map_or_else(|| "REVISION".to_owned(), |healthy| healthy.to_string());
        output.progress(format_args!(
            "the update paused with {} replicas on revision {}; continue it with `capsid workload promote {name}` or undo it with `capsid workload rollback {name} {revision}`",
            status.updated, status.revision
        ));
    }
    Ok(ExitCode::SUCCESS)
}

async fn workload(client: &Client, command: WorkloadCommand, output: Output) -> Result<ExitCode> {
    match command {
        WorkloadCommand::Autoscale(command) => autoscale::run(command, client, output).await,
        WorkloadCommand::Runs(args) => runs(client, &args.target, output).await,
        WorkloadCommand::Wait { target, run } => wait(client, &target, run, output).await,
        WorkloadCommand::Retry {
            target,
            request,
            allow_unknown,
            detach,
        } => retry(client, &target, request, allow_unknown, detach, output).await,
        WorkloadCommand::Revisions(args) => revisions(client, &args.target, output).await,
        WorkloadCommand::Rollback {
            target,
            revision,
            request,
            detach,
        } => rollback(client, &target, revision, request, detach, output).await,
        WorkloadCommand::Action {
            target,
            action,
            replica,
            all: false,
            request,
        } => {
            let request_id = request.announce("action", output);
            run_action(client, &target, &action, replica, request_id, output).await
        }
        WorkloadCommand::Action {
            target,
            action,
            all: true,
            ..
        } => run_action_everywhere(client, &target, &action, output).await,
        WorkloadCommand::Promote {
            target,
            request,
            detach,
        } => promote(client, &target, request, detach, output).await,
        WorkloadCommand::Traffic {
            target,
            percent,
            request,
        } => traffic(client, &target, percent, request, output).await,
        WorkloadCommand::Ls => list(client, output).await,
        WorkloadCommand::Inspect(args) => {
            let inspection: Inspection = client.get(&route::workload(&args.target)).await?;
            output.describe(&inspection)?;
            Ok(ExitCode::SUCCESS)
        }
        WorkloadCommand::Move {
            target,
            node,
            detach,
            force,
            request,
        } => move_workload(client, &target, node, detach, force, request, output).await,
        WorkloadCommand::Rm {
            target,
            volumes,
            request,
        } => remove(client, &target, volumes, request, output).await,
    }
}

async fn runs(client: &Client, target: &Selector, output: Output) -> Result<ExitCode> {
    let runs: Vec<JobRun> = client.get(&route::workload_runs(target)).await?;
    let mut table = Table::new("RUN\tATTEMPTS\tSTATE");
    for run in &runs {
        table.row(format_args!(
            "{}\t{}\t{}",
            run.id,
            run.attempts,
            display::job_state_name(&run.state)
        ));
    }

    output.table(&runs, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn wait(
    client: &Client,
    target: &Selector,
    run: Option<JobRunId>,
    output: Output,
) -> Result<ExitCode> {
    let inspection: Inspection = client.get(&route::workload(target)).await?;
    let id = run
        .or(inspection.workload.job)
        .ok_or_else(|| Error::invalid("workload is a service, not a finite job"))?;
    let result = follow::job(client, inspection.workload.id, id, output).await?;
    display::job(&result, output)?;
    Ok(follow::job_exit(&result))
}

async fn retry(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    allow_unknown: bool,
    detach: bool,
    output: Output,
) -> Result<ExitCode> {
    let request = RetryRequest {
        request_id: request.announce("job retry", output),
        allow_unknown,
    };
    let inspection: Inspection = client
        .post(&route::workload_retry(target), &request)
        .await?;
    follow::submission(client, inspection, detach, output).await
}

async fn revisions(client: &Client, target: &Selector, output: Output) -> Result<ExitCode> {
    let revisions: Vec<RevisionInspection> = client.get(&route::workload_revisions(target)).await?;
    output.table(&revisions, display::revisions(&revisions))?;
    Ok(ExitCode::SUCCESS)
}

async fn rollback(
    client: &Client,
    target: &Selector,
    revision: RevisionId,
    request: RequestArgs,
    detach: bool,
    output: Output,
) -> Result<ExitCode> {
    let request = RollbackRequest {
        request_id: request.announce("rollback", output),
        revision,
    };
    let inspection: Inspection = client
        .post(&route::workload_rollback(target), &request)
        .await?;
    settle(client, inspection, detach, output).await
}

async fn run_action(
    client: &Client,
    target: &Selector,
    action: &Name,
    ordinal: Option<u16>,
    request_id: RequestId,
    output: Output,
) -> Result<ExitCode> {
    let request = ActionRequest {
        request_id,
        ordinal,
    };
    let started: ActionStarted = client
        .post(&route::workload_action(target, action), &request)
        .await?;
    let status = format!(
        "{}?instance={}&attempt={}",
        route::workload_action_status(target, action, request_id),
        started.instance,
        started.attempt,
    );
    exec::finish(client, status, started.result, request_id, output).await
}

// Runs the action in each bound replica in turn; the exit code is the last
// failure's, if any.
async fn run_action_everywhere(
    client: &Client,
    target: &Selector,
    action: &Name,
    output: Output,
) -> Result<ExitCode> {
    let inspection: Inspection = client.get(&route::workload(target)).await?;
    let mut code = ExitCode::SUCCESS;
    for replica in &inspection.workload.replicas {
        if !matches!(replica.state, State::Bound { .. }) {
            continue;
        }

        output.progress(format_args!("replica {}", replica.ordinal));
        let outcome = run_action(
            client,
            target,
            action,
            Some(replica.ordinal),
            RequestId::new(),
            output,
        )
        .await?;
        if outcome != ExitCode::SUCCESS {
            code = outcome;
        }
    }
    Ok(code)
}

async fn promote(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    detach: bool,
    output: Output,
) -> Result<ExitCode> {
    let request = PromoteRequest {
        request_id: request.announce("promote", output),
    };
    let inspection: Inspection = client
        .post(&route::workload_promote(target), &request)
        .await?;
    settle(client, inspection, detach, output).await
}

async fn traffic(
    client: &Client,
    target: &Selector,
    percent: u8,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request = TrafficRequest {
        request_id: request.announce("traffic", output),
        percent,
    };
    let inspection: Inspection = client
        .post(&route::workload_traffic(target), &request)
        .await?;
    output.describe(&inspection)?;
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let mut workloads: Vec<Workload> = client.list(route::WORKLOADS).await?;
    workloads.sort_by(|one, other| one.name.cmp(&other.name));
    let mut table = Table::listing(client, display::WORKLOAD_COLUMNS).await?;
    display::workload_rows(&mut table, &workloads);
    output.table(&workloads, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn move_workload(
    client: &Client,
    target: &Selector,
    node: Option<NodeId>,
    detach: bool,
    force: bool,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request = MoveRequest {
        request_id: request.announce("service move", output),
        node,
        force,
    };
    let record: Relocation = client.post(&route::workload_move(target), &request).await?;
    instance::follow_move(client, record, detach, output).await?;
    Ok(ExitCode::SUCCESS)
}

async fn remove(
    client: &Client,
    target: &Selector,
    volumes: bool,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request = RemoveRequest {
        request_id: request.announce("workload removal", output),
        volumes,
    };
    let inspection: Inspection = client
        .post(&route::workload_remove(target), &request)
        .await?;
    display::workload(&follow::removal(client, inspection).await?, output)?;
    Ok(ExitCode::SUCCESS)
}
