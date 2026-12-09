mod autoscale;
mod display;
mod follow;

use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    JobRunId, Name, NodeId, RequestId, RevisionId,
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
    output, project,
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

    // Show what the deploy would change, and where each replica would go,
    // without deploying.
    #[arg(long, conflicts_with_all = ["detach", "expect"])]
    plan: bool,

    // `new`, or the generation a plan printed: the deploy fails if the
    // workload changed since.
    #[arg(long, value_parser = parse_expectation)]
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
    target: String,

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
        target: String,

        #[arg(long)]
        run: Option<JobRunId>,
    },

    Retry {
        target: String,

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

    // Moves a single-replica service with volumes to another worker: the
    // replica stops, its volumes move, and a revision that names them starts
    // the service there.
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

    Rollback {
        target: String,

        revision: RevisionId,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long, short = 'd')]
        detach: bool,
    },

    // Continues an update that paused after its canaries.
    Promote {
        target: String,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(long, short = 'd')]
        detach: bool,
    },

    // Sets the percentage of traffic the canaries take while the update waits
    // for promotion.
    Traffic {
        target: String,

        #[arg(value_parser = clap::value_parser!(u8).range(1..=99))]
        percent: u8,

        #[command(flatten)]
        request: RequestArgs,
    },

    // Runs one of the actions the workload's manifest declares.
    Action {
        target: String,

        action: Name,

        // The replica to run in; the lowest ready one when neither is given.
        #[arg(long, conflicts_with = "all")]
        replica: Option<u16>,

        // Run in every replica with an instance, one after another, each
        // with its own request.
        #[arg(long, conflicts_with = "request_id")]
        all: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: String,

        // Also remove the volumes a stateful workload's replicas own.
        #[arg(long)]
        volumes: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Deploy(args) => deploy(client, args, json).await,
        Command::Scale(args) => scale(client, args, json).await,
        Command::Workload(command) => workload(client, command, json).await,
    }
}

async fn deploy(client: &Client, args: DeployArgs, json: bool) -> Result<ExitCode> {
    let mut spec: Spec = read_definition(&args.file)?;
    if let Some(selector) = args.egress_policy {
        spec.template.launch.egress = egress::selection(client, &selector).await?;
    }

    if args.plan {
        let plan: DeployPlan = client
            .post(route::WORKLOAD_PLANS, &PlanRequest { spec })
            .await?;
        display::plan(&plan, &args.file, json)?;
        return Ok(ExitCode::SUCCESS);
    }

    let request = DeployRequest {
        request_id: args.request.announce("deploy", json),
        spec,
        expect: args.expect,
    };
    let inspection: Inspection = client.post(route::WORKLOADS, &request).await?;
    if inspection.job_submission.is_some() {
        return follow::submission(client, inspection, args.detach, json).await;
    }

    settle(client, inspection, args.detach, json).await
}

async fn scale(client: &Client, args: ScaleArgs, json: bool) -> Result<ExitCode> {
    if args.replicas > MAX_REPLICAS {
        return Err(Error::invalid("service replicas must be 0..16"));
    }

    let request = ScaleRequest {
        request_id: args.request.announce("scale", json),
        replicas: args.replicas,
    };
    let path = route::workload_scale(route::selector(&args.target)?);
    let inspection: Inspection = client.post(&path, &request).await?;
    settle(client, inspection, args.detach, json).await
}

async fn run_action(
    client: &Client,
    target: &str,
    action: &Name,
    ordinal: Option<u16>,
    request_id: RequestId,
    json: bool,
) -> Result<ExitCode> {
    let selector = route::selector(target)?;
    let request = ActionRequest {
        request_id,
        ordinal,
    };
    let started: ActionStarted = client
        .post(&route::workload_action(selector, action), &request)
        .await?;
    let status = format!(
        "{}?instance={}&attempt={}",
        route::workload_action_status(selector, action, request_id),
        started.instance,
        started.attempt,
    );
    exec::finish(client, status, started.result, request_id, json).await
}

async fn settle(
    client: &Client,
    inspection: Inspection,
    detach: bool,
    json: bool,
) -> Result<ExitCode> {
    let inspection = if detach {
        inspection
    } else {
        follow::service(client, inspection).await?
    };
    display::workload(&inspection, json)?;
    let workload = &inspection.workload;
    if !json
        && let Some(status) = &workload.update_status
        && status.state == UpdateState::Paused
    {
        let name = &workload.name;
        let revision = workload
            .healthy
            .map_or_else(|| "REVISION".to_owned(), |healthy| healthy.to_string());
        eprintln!(
            "the update paused with {} replicas on revision {}; continue it with `capsid workload promote {name}` or undo it with `capsid workload rollback {name} {revision}`",
            status.updated, status.revision
        );
    }
    Ok(ExitCode::SUCCESS)
}

async fn workload(client: &Client, command: WorkloadCommand, json: bool) -> Result<ExitCode> {
    match command {
        WorkloadCommand::Autoscale(command) => autoscale::run(command, client, json).await?,
        WorkloadCommand::Runs(args) => {
            let path = route::workload_runs(route::selector(&args.target)?);
            let runs: Vec<JobRun> = client.get(&path).await?;
            output::show(json, &runs, |out| {
                writeln!(out, "RUN\tATTEMPTS\tSTATE")?;
                for run in &runs {
                    writeln!(
                        out,
                        "{}\t{}\t{}",
                        run.id,
                        run.attempts,
                        display::job_state_name(&run.state)
                    )?;
                }
                Ok(())
            })?;
        }
        WorkloadCommand::Wait { target, run } => {
            let inspection: Inspection = client.get(&path(&target)?).await?;
            let id = run
                .or(inspection.workload.job)
                .ok_or_else(|| Error::invalid("workload is a service, not a finite job"))?;
            let result = follow::job(client, inspection.workload.id, id, json).await?;
            display::job(&result, json)?;
            return Ok(follow::job_exit(&result));
        }
        WorkloadCommand::Retry {
            target,
            request,
            allow_unknown,
            detach,
        } => {
            let request = RetryRequest {
                request_id: request.announce("job retry", json),
                allow_unknown,
            };
            let path = route::workload_retry(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            return follow::submission(client, inspection, detach, json).await;
        }
        WorkloadCommand::Revisions(args) => {
            let path = route::workload_revisions(route::selector(&args.target)?);
            let revisions: Vec<RevisionInspection> = client.get(&path).await?;
            output::show(json, &revisions, |out| display::revisions(out, &revisions))?;
        }
        WorkloadCommand::Rollback {
            target,
            revision,
            request,
            detach,
        } => {
            let request = RollbackRequest {
                request_id: request.announce("rollback", json),
                revision,
            };
            let path = route::workload_rollback(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            return settle(client, inspection, detach, json).await;
        }
        WorkloadCommand::Action {
            target,
            action,
            replica,
            all,
            request,
        } => {
            if !all {
                let request_id = request.announce("action", json);
                return run_action(client, &target, &action, replica, request_id, json).await;
            }

            let inspection: Inspection = client
                .get(&route::workload(route::selector(&target)?))
                .await?;
            let mut code = ExitCode::SUCCESS;
            for replica in &inspection.workload.replicas {
                if !matches!(replica.state, State::Bound { .. }) {
                    continue;
                }

                if !json {
                    eprintln!("replica {}", replica.ordinal);
                }

                let request_id = RequestId::new();
                let outcome = run_action(
                    client,
                    &target,
                    &action,
                    Some(replica.ordinal),
                    request_id,
                    json,
                )
                .await?;
                if outcome != ExitCode::SUCCESS {
                    code = outcome;
                }
            }
            return Ok(code);
        }
        WorkloadCommand::Promote {
            target,
            request,
            detach,
        } => {
            let request = PromoteRequest {
                request_id: request.announce("promote", json),
            };
            let path = route::workload_promote(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            return settle(client, inspection, detach, json).await;
        }
        WorkloadCommand::Traffic {
            target,
            percent,
            request,
        } => {
            let request = TrafficRequest {
                request_id: request.announce("traffic", json),
                percent,
            };
            let path = route::workload_traffic(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            output::describe(json, &inspection)?;
        }
        WorkloadCommand::Ls => {
            let workloads: Vec<Workload> = client.get(route::WORKLOADS).await?;
            let projects = project::column(client).await?;
            output::show(json, &workloads, |out| {
                display::workloads(out, &workloads, projects.as_ref())
            })?;
        }
        WorkloadCommand::Inspect(args) => {
            let inspection: Inspection = client.get(&path(&args.target)?).await?;
            output::describe(json, &inspection)?;
        }
        WorkloadCommand::Move {
            target,
            node,
            detach,
            force,
            request,
        } => {
            let request = MoveRequest {
                request_id: request.announce("service move", json),
                node,
                force,
            };
            let path = route::workload_move(route::selector(&target)?);
            let record: Relocation = client.post(&path, &request).await?;
            instance::follow_move(client, record, detach, json).await?;
        }
        WorkloadCommand::Rm {
            target,
            volumes,
            request,
        } => {
            let request = RemoveRequest {
                request_id: request.announce("workload removal", json),
                volumes,
            };
            let path = route::workload_remove(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            display::workload(&follow::removal(client, inspection).await?, json)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn path(target: &str) -> Result<String> {
    Ok(route::workload(route::selector(target)?))
}
