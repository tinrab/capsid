mod autoscale;
mod display;
pub(crate) mod follow;

use std::{collections::BTreeMap, path::PathBuf, process::ExitCode};

use capsid_client::{Client, Query};
use capsid_error::{Error, Result};
use capsid_model::{
    JobRunId, Launch, Name, RequestId, RevisionId, Selector,
    api::route,
    job::{RetryRequest, Run as JobRun, Settings},
    relocation::Relocation,
    workload::{
        ActionRequest, ActionStarted, DeployPlan, DeployRequest, Expectation, Inspection, Kind,
        MAX_REPLICAS, PlanRequest, PromoteRequest, RemoveRequest, RevisionInspection,
        RollbackRequest, ScaleRequest, Spec, State, Template, TrafficRequest, UpdateState,
        Workload,
    },
};
use clap::{Args, Subcommand};

use crate::{
    build::{build_manifest, image_to_plan},
    cli::{ConfirmArgs, MoveArgs, RequestArgs, TargetArgs, TimeoutArgs, WaitArgs, parse},
    definition::read_manifest,
    egress::EgressArgs,
    instance::{self, exec},
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Create or update the workload of a manifest, or run its job, and wait for the result"
    )]
    Deploy(DeployArgs),

    #[command(subcommand, about = "Services and jobs from manifests")]
    Workload(WorkloadCommand),

    #[command(about = "Change how many replicas a service has")]
    Scale(ScaleArgs),
}

#[derive(Args)]
#[command(mut_arg("egress", |arg| arg.help(
    "Where the workload may connect, instead of what the manifest says: `none` or `public`"
)))]
pub(crate) struct DeployArgs {
    file: PathBuf,

    #[command(flatten)]
    egress: EgressArgs,

    #[command(flatten)]
    wait: WaitArgs,

    #[arg(
        long,
        conflicts_with_all = ["detach", "expect"],
        help = "Show what the deploy would change, and where each replica would go, without deploying"
    )]
    plan: bool,

    #[arg(
        long,
        value_parser = parse::expectation,
        help = "`new`, or the generation a plan printed: the deploy fails if the workload changed since"
    )]
    expect: Option<Expectation>,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct ScaleArgs {
    target: Selector,

    #[arg(long, value_parser = clap::value_parser!(u16).range(..=i64::from(MAX_REPLICAS)))]
    replicas: u16,

    #[command(flatten)]
    wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum WorkloadCommand {
    #[command(subcommand, about = "Autoscaling of a service")]
    Autoscale(autoscale::Command),

    #[command(about = "List the runs of a job")]
    Runs(TargetArgs),

    #[command(about = "Wait for a run of a job, the last one by default, and exit as it did")]
    Wait {
        target: Selector,

        #[arg(long, help = "The run to wait for; the last one by default")]
        run: Option<JobRunId>,

        #[command(flatten)]
        timeout: TimeoutArgs,
    },

    #[command(about = "Run a failed job again")]
    Retry {
        target: Selector,

        #[arg(
            long,
            help = "Run the job again even if the lost worker may still be running it"
        )]
        allow_unknown: bool,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the workloads")]
    Ls,

    #[command(about = "Show a workload")]
    Inspect(TargetArgs),

    #[command(about = "List a workload's revisions")]
    Revisions(TargetArgs),

    #[command(
        about = "Move a single-replica service with volumes to another worker: the replica stops, its volumes move, and a revision that names them starts the service there"
    )]
    Move(MoveArgs),

    #[command(about = "Deploy an earlier revision again")]
    Rollback {
        target: Selector,

        revision: RevisionId,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Continue an update that paused after its canaries")]
    Promote {
        target: Selector,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Set the percentage of traffic the canaries take while the update waits for promotion"
    )]
    Traffic {
        target: Selector,

        #[arg(value_parser = clap::value_parser!(u8).range(1..=99))]
        percent: u8,
    },

    #[command(about = "Run one of the actions the workload's manifest declares")]
    Action(ActionArgs),

    #[command(about = "Remove a workload with its instances; its volumes stay unless --volumes")]
    Rm {
        target: Selector,

        #[arg(
            long,
            help = "Also remove the volumes a stateful workload's replicas own, which needs --yes"
        )]
        volumes: bool,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },
}

#[derive(Args)]
pub(crate) struct ActionArgs {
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
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy(args) => deploy(client, args, output).await,
        Command::Scale(args) => {
            let request = ScaleRequest {
                request_id: args.request.announce("scale", output),
                replicas: args.replicas,
            };
            let path = route::workload_scale(&args.target);
            let inspection: Inspection = client.post(&path, &request).await?;
            settle(client, inspection, args.wait, output).await
        }
        Command::Workload(command) => workload(client, command, output).await,
    }
}

async fn deploy(client: &Client, args: DeployArgs, output: Output) -> Result<ExitCode> {
    let (mut spec, build): (Spec, _) = read_manifest(&args.file)?;
    let launch = &mut spec.template.launch;
    if let Some(egress) = args.egress.choice(client).await? {
        launch.egress = egress;
    }

    if args.plan {
        if build.is_some() {
            launch.image = image_to_plan(client, &launch.image, output).await?;
        }

        let plan: DeployPlan = client
            .post(route::WORKLOAD_PLANS, &PlanRequest { spec })
            .await?;
        display::plan(&plan, &args.file, output)?;
        return Ok(ExitCode::SUCCESS);
    }

    if let Some(build) = build {
        launch.image = build_manifest(client, &launch.image, build, output).await?;
    }

    let request = DeployRequest {
        request_id: args.request.announce("deploy", output),
        spec,
        expect: args.expect,
    };
    let inspection: Inspection = client.post(route::WORKLOADS, &request).await?;
    if inspection.job_submission.is_some() {
        return follow::submission(
            client,
            inspection,
            args.wait.or(follow::SETTLE_TIMEOUT),
            output,
        )
        .await;
    }

    settle(client, inspection, args.wait, output).await
}

async fn settle(
    client: &Client,
    inspection: Inspection,
    wait: WaitArgs,
    output: Output,
) -> Result<ExitCode> {
    let inspection = match wait.or(follow::SETTLE_TIMEOUT) {
        Some(timeout) => follow::service(client, inspection, timeout).await?,
        None => inspection,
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
        WorkloadCommand::Autoscale(command) => {
            return autoscale::run(command, client, output).await;
        }
        WorkloadCommand::Runs(args) => runs(client, &args.target, output).await?,
        WorkloadCommand::Wait {
            target,
            run,
            timeout,
        } => {
            let inspection: Inspection = client.get(&route::workload(&target)).await?;
            let id = run
                .or(inspection.workload.job)
                .ok_or_else(|| Error::invalid("workload is a service, not a finite job"))?;
            let timeout = timeout.or(follow::SETTLE_TIMEOUT);
            let result = follow::job(client, inspection.workload.id, id, timeout, output).await?;
            display::job(&result, output)?;
            return Ok(follow::job_exit(&result, output));
        }
        WorkloadCommand::Retry {
            target,
            allow_unknown,
            wait,
            request,
        } => {
            let request = RetryRequest {
                request_id: request.announce("job retry", output),
                allow_unknown,
            };
            let inspection: Inspection = client
                .post(&route::workload_retry(&target), &request)
                .await?;
            return follow::submission(client, inspection, wait.or(follow::SETTLE_TIMEOUT), output)
                .await;
        }
        WorkloadCommand::Revisions(args) => {
            let revisions: Vec<RevisionInspection> =
                client.get(&route::workload_revisions(&args.target)).await?;
            output.table(&revisions, display::revisions(&revisions))?;
        }
        WorkloadCommand::Rollback {
            target,
            revision,
            wait,
            request,
        } => {
            let request = RollbackRequest {
                request_id: request.announce("rollback", output),
                revision,
            };
            let inspection: Inspection = client
                .post(&route::workload_rollback(&target), &request)
                .await?;
            return settle(client, inspection, wait, output).await;
        }
        WorkloadCommand::Action(args) if args.all => {
            return run_action_everywhere(client, args, output).await;
        }
        WorkloadCommand::Action(args) => {
            let request = ActionRequest {
                request_id: args.request.announce("action", output),
                ordinal: args.replica,
            };
            return run_action(client, &args.target, &args.action, request, output).await;
        }
        WorkloadCommand::Promote {
            target,
            wait,
            request,
        } => {
            let request = PromoteRequest {
                request_id: request.announce("promote", output),
            };
            let inspection: Inspection = client
                .post(&route::workload_promote(&target), &request)
                .await?;
            return settle(client, inspection, wait, output).await;
        }
        WorkloadCommand::Traffic { target, percent } => {
            let request = TrafficRequest { percent };
            let inspection: Inspection = client
                .post(&route::workload_traffic(&target), &request)
                .await?;
            display::workload(&inspection, output)?;
        }
        WorkloadCommand::Ls => list(client, output).await?,
        WorkloadCommand::Inspect(args) => {
            let inspection: Inspection = client.get(&route::workload(&args.target)).await?;
            output.describe(&inspection)?;
        }
        WorkloadCommand::Move(args) => {
            let request = args.request("workload move", output);
            let record: Relocation = client
                .post(&route::workload_move(&args.target), &request)
                .await?;
            instance::follow_move(client, record, args.wait, output).await?;
        }
        WorkloadCommand::Rm {
            target,
            volumes,
            confirm,
            wait,
            request,
        } => {
            if volumes {
                confirm.require("the workload and the volumes of its replicas")?;
            }

            let request = RemoveRequest {
                request_id: request.announce("workload removal", output),
                volumes,
            };
            let mut inspection: Inspection = client
                .post(&route::workload_remove(&target), &request)
                .await?;
            if let Some(timeout) = wait.or(follow::SETTLE_TIMEOUT) {
                inspection = follow::removal(client, inspection, timeout).await?;
            }

            display::workload(&inspection, output)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn runs(client: &Client, target: &Selector, output: Output) -> Result<()> {
    let runs: Vec<JobRun> = client.list(&route::workload_runs(target)).await?;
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
    Ok(())
}

async fn run_action(
    client: &Client,
    target: &Selector,
    action: &Name,
    request: ActionRequest,
    output: Output,
) -> Result<ExitCode> {
    let started: ActionStarted = client
        .post(&route::workload_action(target, action), &request)
        .await?;
    let id = request.request_id;
    let read = Query::new(route::workload_action_status(target, action, id))
        .with("instance", started.instance)
        .with("attempt", started.attempt);
    exec::follow(client, read, started.result, output).await
}

// Runs the action in each bound replica in turn; the exit code is the last
// failure's, if any.
async fn run_action_everywhere(
    client: &Client,
    args: ActionArgs,
    output: Output,
) -> Result<ExitCode> {
    let inspection: Inspection = client.get(&route::workload(&args.target)).await?;
    let mut code = ExitCode::SUCCESS;
    for replica in &inspection.workload.replicas {
        if !matches!(replica.state, State::Bound { .. }) {
            continue;
        }

        output.progress(format_args!("replica {}", replica.ordinal));
        let request = ActionRequest {
            request_id: RequestId::new(),
            ordinal: Some(replica.ordinal),
        };
        let outcome = run_action(client, &args.target, &args.action, request, output).await?;
        if outcome != ExitCode::SUCCESS {
            code = outcome;
        }
    }
    Ok(code)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let mut workloads: Vec<Workload> = client.list(route::WORKLOADS).await?;
    workloads.sort_by(|one, other| one.name.cmp(&other.name));
    let mut table = Table::listing(client, display::WORKLOAD_COLUMNS).await?;
    display::workload_rows(&mut table, &workloads);
    output.table(&workloads, table)?;
    Ok(())
}

// One replica of `launch` as a workload of `kind`.
pub(crate) fn single(name: Name, kind: Kind, job: Option<Settings>, launch: Launch) -> Spec {
    Spec {
        failover: Default::default(),
        autoscale: None,
        disruption: Default::default(),
        replicas: 1,
        template: Template {
            name,
            kind,
            tcp: Default::default(),
            job,
            update: Default::default(),
            volumes: BTreeMap::new(),
            ordering: Default::default(),
            actions: BTreeMap::new(),
            launch,
            seed: None,
            sleep_after_ms: None,
            standby: None,
            standby_every_ms: None,
        },
    }
}
