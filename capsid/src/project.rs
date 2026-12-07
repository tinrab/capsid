use std::{collections::BTreeMap, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Category, ProjectId,
    access::Whoami,
    api::route,
    cluster::Labels,
    project::{
        Budget, CreateRequest, EgressMode, Inspection, Limit, PortRange, Project, Quota,
        RemoveRequest, RuntimeChoice, Transition, UpdateRequest, parse_mib,
    },
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::{cli::RequestArgs, daemon, output};

// How often `project rm --purge --wait` checks the project; the controller
// advances a purge once a second.
const PURGE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default, Args)]
pub(crate) struct QuotaArgs {
    #[arg(long)]
    vcpus: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    memory: Option<u64>,

    #[arg(long)]
    gpus: Option<u64>,

    #[arg(long)]
    instances: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    disk: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    snapshots: Option<u64>,

    #[arg(long)]
    sessions: Option<u64>,

    #[arg(long)]
    networks: Option<u64>,

    #[arg(long)]
    ledgers: Option<u64>,

    #[arg(long)]
    pools: Option<u64>,

    #[arg(long)]
    durable_classes: Option<u64>,

    #[arg(long)]
    scripts: Option<u64>,

    #[arg(long)]
    workloads: Option<u64>,

    #[arg(long)]
    job_groups: Option<u64>,

    #[arg(long)]
    templates: Option<u64>,

    #[arg(long)]
    workspaces: Option<u64>,

    #[arg(long)]
    tokens: Option<u64>,
}

impl QuotaArgs {
    fn limits(&self) -> Vec<(Limit, u64)> {
        [
            (Limit::Vcpus, self.vcpus),
            (Limit::MemoryMib, self.memory),
            (Limit::Gpus, self.gpus),
            (Limit::Instances, self.instances),
            (Limit::DiskMib, self.disk),
            (Limit::SnapshotMib, self.snapshots),
            (Limit::Sessions, self.sessions),
            (Limit::Networks, self.networks),
            (Limit::Ledgers, self.ledgers),
            (Limit::Pools, self.pools),
            (Limit::DurableClasses, self.durable_classes),
            (Limit::Scripts, self.scripts),
            (Limit::Workloads, self.workloads),
            (Limit::JobGroups, self.job_groups),
            (Limit::Templates, self.templates),
            (Limit::Workspaces, self.workspaces),
            (Limit::Tokens, self.tokens),
        ]
        .into_iter()
        .filter_map(|(limit, value)| value.map(|value| (limit, value)))
        .collect()
    }
}

// What a project may spend: budgets on meters, and API request rates.
#[derive(Default, Args)]
pub(crate) struct SpendArgs {
    // A budget such as `vcpu_seconds=36000/day` or `instance_seconds=86400/month:stop`;
    // the budgets given replace the project's.
    #[arg(long = "budget")]
    budgets: Vec<Budget>,

    #[arg(long, conflicts_with = "budgets")]
    clear_budgets: bool,

    // API requests a minute each daemon serves the project, or `none`.
    #[arg(long, value_parser = parse_rate)]
    requests_per_minute: Option<Rate>,

    // API requests a minute each daemon serves each of the project's tokens,
    // or `none`.
    #[arg(long, value_parser = parse_rate)]
    token_requests_per_minute: Option<Rate>,
}

// A request rate, or none to remove it.
#[derive(Clone, Copy)]
struct Rate(Option<u32>);

impl SpendArgs {
    fn budgets(&self) -> Option<Vec<Budget>> {
        if self.clear_budgets {
            Some(Vec::new())
        } else if self.budgets.is_empty() {
            None
        } else {
            Some(self.budgets.clone())
        }
    }
}

fn parse_rate(value: &str) -> Result<Rate> {
    match value {
        "none" => Ok(Rate(None)),
        value => value
            .parse()
            .map(|rate| Rate(Some(rate)))
            .map_err(|_| Error::invalid("a rate is a number of requests a minute, or none")),
    }
}

#[derive(Args)]
pub(crate) struct PolicyArgs {
    // Allowed runtimes, such as `firecracker` or `docker/gvisor`.
    #[arg(long, value_delimiter = ',')]
    runtimes: Option<Vec<RuntimeChoice>>,

    #[arg(long)]
    gpus_allowed: Option<bool>,

    // An inclusive range such as 20000-20999, or `none`.
    #[arg(long)]
    host_ports: Option<String>,

    #[arg(long)]
    public_bind: Option<bool>,

    #[arg(long)]
    egress: Option<EgressMode>,

    // Labels every placement in the project must match.
    #[arg(long = "placement", value_parser = daemon::label)]
    placement: Vec<(String, String)>,

    #[arg(long)]
    clear_placement: bool,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[command(flatten)]
        quota: QuotaArgs,

        #[command(flatten)]
        spend: SpendArgs,

        // A label the provider keeps on the project, such as `customer=acme`.
        #[arg(long = "label", value_parser = daemon::label)]
        labels: Vec<(String, String)>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls {
        // Lists only projects with these labels, as `KEY=VALUE[,KEY=VALUE]`.
        #[arg(long)]
        selector: Option<Labels>,
    },

    Inspect {
        target: Option<String>,
    },

    Usage {
        target: Option<String>,
    },

    Set {
        target: String,

        #[command(flatten)]
        quota: QuotaArgs,

        // Clears a limit, such as `vcpus` or `memory_mib`; a cleared count
        // limit, such as `networks`, returns to its default share.
        #[arg(long = "unset")]
        unset: Vec<Limit>,

        #[command(flatten)]
        policy: PolicyArgs,

        #[command(flatten)]
        spend: SpendArgs,

        #[arg(long = "label", value_parser = daemon::label)]
        labels: Vec<(String, String)>,

        #[arg(long = "unlabel")]
        unlabels: Vec<String>,
    },

    // Refuses new instances, runs, deploys, and claims in the project and
    // stops what runs; reads still work.
    Suspend {
        target: String,
    },

    // Starts again what suspension stopped.
    Resume {
        target: String,
    },

    // Removes an empty project. With `--purge`, removes everything in it
    // first: the controller stops and removes its instances and its other
    // records, then the project.
    Rm {
        target: String,

        #[arg(long)]
        purge: bool,

        // Waits until the purge has removed the project.
        #[arg(long, requires = "purge")]
        wait: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

fn update(
    quota: &QuotaArgs,
    unset: Vec<Limit>,
    policy: PolicyArgs,
    spend: &SpendArgs,
    labels: BTreeMap<String, Option<String>>,
) -> Result<UpdateRequest> {
    let mut limits: Vec<(Limit, Option<u64>)> = quota
        .limits()
        .into_iter()
        .map(|(limit, value)| (limit, Some(value)))
        .collect();
    limits.extend(unset.into_iter().map(|limit| (limit, None)));
    let host_ports = policy
        .host_ports
        .map(|range| match range.as_str() {
            "none" => Ok(None),
            range => range.parse::<PortRange>().map(Some),
        })
        .transpose()?;
    let placement = if policy.clear_placement {
        Some(Labels::default())
    } else if policy.placement.is_empty() {
        None
    } else {
        Some(Labels::try_from(
            policy.placement.into_iter().collect::<BTreeMap<_, _>>(),
        )?)
    };
    Ok(UpdateRequest {
        limits,
        runtimes: policy
            .runtimes
            .map(|runtimes| runtimes.into_iter().collect()),
        gpus: policy.gpus_allowed,
        host_ports,
        public_bind: policy.public_bind,
        egress: policy.egress,
        placement,
        labels,
        budgets: spend.budgets(),
        requests_per_minute: spend.requests_per_minute.map(|rate| rate.0),
        token_requests_per_minute: spend.token_requests_per_minute.map(|rate| rate.0),
    })
}

// The project named on the command line, or the selected one.
pub(crate) async fn current(client: &Client, target: Option<String>) -> Result<String> {
    if let Some(target) = target {
        return Ok(target);
    }

    let whoami: Whoami = client.get(route::WHOAMI).await?;
    whoami
        .project
        .ok_or_else(|| Error::invalid("name a project; every project is selected"))
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            quota,
            spend,
            labels,
            request,
        } => {
            let mut limits = Quota::default();
            for (limit, value) in quota.limits() {
                limits.set(limit, Some(value))?;
            }

            limits.budgets = spend.budgets().unwrap_or_default();
            limits.requests_per_minute = spend.requests_per_minute.and_then(|rate| rate.0);
            limits.token_requests_per_minute =
                spend.token_requests_per_minute.and_then(|rate| rate.0);
            let request = CreateRequest {
                request_id: request.announce("project", json),
                name,
                quota: limits,
                policy: None,
                labels: Labels::try_from(labels.into_iter().collect::<BTreeMap<_, _>>())?,
            };
            let project: Project = client.post(route::PROJECTS, &request).await?;
            output::describe(json, &project)?;
        }
        Command::Ls { selector } => {
            let path = match selector {
                Some(selector) => format!("{}?selector={selector}", route::PROJECTS),
                None => route::PROJECTS.to_owned(),
            };
            let projects: Vec<Project> = client.get(&path).await?;
            output::describe(json, &projects)?;
        }
        Command::Inspect { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client.get(&route::project(target)).await?;
            output::describe(json, &inspection)?;
        }
        Command::Usage { target } => {
            let target = current(client, target).await?;
            let inspection: Inspection = client.get(&route::project(target)).await?;
            output::describe(json, &usage(&inspection))?;
        }
        Command::Set {
            target,
            quota,
            unset,
            policy,
            spend,
            labels,
            unlabels,
        } => {
            let labels = labels
                .into_iter()
                .map(|(key, value)| (key, Some(value)))
                .chain(unlabels.into_iter().map(|key| (key, None)))
                .collect();
            let request = update(&quota, unset, policy, &spend, labels)?;
            let project: Project = client.post(&route::project(target), &request).await?;
            output::describe(json, &project)?;
        }
        Command::Suspend { target } => {
            let transition: Transition = client
                .post(&route::project_suspend(target), &serde_json::json!({}))
                .await?;
            output::describe(json, &transition)?;
        }
        Command::Resume { target } => {
            let transition: Transition = client
                .post(&route::project_resume(target), &serde_json::json!({}))
                .await?;
            output::describe(json, &transition)?;
        }
        Command::Rm {
            target,
            purge,
            wait,
            request,
        } => {
            let request = RemoveRequest {
                request_id: request.announce("project removal", json),
                purge,
            };
            let project: Project = client
                .post(&route::project_remove(target), &request)
                .await?;
            if wait {
                purged(client, &project, json).await?;
            }

            output::describe(json, &project)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// Waits until the controller has removed a project being purged, printing
// what holds it up whenever that changes.
async fn purged(client: &Client, project: &Project, json: bool) -> Result<()> {
    let path = route::project(project.id.to_string());
    let mut shown = None;
    loop {
        let inspection: Inspection = match client.get(&path).await {
            Ok(inspection) => inspection,
            Err(error) if error.category() == Category::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let blocked = inspection
            .project
            .removal
            .and_then(|removal| removal.blocked);
        if blocked != shown {
            if let Some(reason) = &blocked
                && !json
            {
                eprintln!("waiting: {reason}");
            }

            shown = blocked;
        }

        tokio::time::sleep(PURGE_INTERVAL).await;
    }
}

#[derive(Serialize)]
struct Used {
    limit: &'static str,
    used: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    quota: Option<u64>,
    unit: &'static str,
}

fn usage(inspection: &Inspection) -> Vec<Used> {
    Limit::ALL
        .into_iter()
        .map(|limit| Used {
            limit: limit.as_str(),
            used: inspection.usage.get(limit),
            quota: inspection.project.limit(limit),
            unit: limit.unit(),
        })
        .collect()
}

// Project names for the PROJECT column that listings across every project
// add; None when the listing covers one project.
pub(crate) async fn column(client: &Client) -> Result<Option<ProjectNames>> {
    if !client.lists_all_projects() {
        return Ok(None);
    }

    let projects: Vec<Project> = client.get(route::PROJECTS).await?;
    Ok(Some(ProjectNames(
        projects
            .into_iter()
            .map(|project| (project.id, project.name))
            .collect(),
    )))
}

pub(crate) struct ProjectNames(BTreeMap<ProjectId, String>);

impl ProjectNames {
    pub(crate) fn header(names: Option<&Self>) -> &'static str {
        if names.is_some() { "PROJECT\t" } else { "" }
    }

    pub(crate) fn cell(names: Option<&Self>, project: ProjectId) -> String {
        names.map_or_else(String::new, |names| {
            let name = names
                .0
                .get(&project)
                .cloned()
                .unwrap_or_else(|| project.to_string());
            format!("{name}\t")
        })
    }
}
