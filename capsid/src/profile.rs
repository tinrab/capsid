use std::{collections::BTreeMap, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    api::route,
    cluster::Labels,
    placement::Tolerations,
    profile::{self, Ceiling, LimitsUpdate, PolicyUpdate, Profile, ProfileList, ProfileUpdate},
    project::{Budget, EgressMode, Limit, PortRange, RuntimeChoice, parse_mib},
};
use clap::{Args, Subcommand};

use crate::{daemon, output};

#[derive(Args)]
struct QuotaArgs {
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
    workspaces: Option<u64>,

    #[arg(long)]
    tokens: Option<u64>,

    // Projects below, counted through every level.
    #[arg(long)]
    projects: Option<u64>,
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
            (Limit::Workspaces, self.workspaces),
            (Limit::Tokens, self.tokens),
            (Limit::Projects, self.projects),
        ]
        .into_iter()
        .filter_map(|(limit, value)| value.map(|value| (limit, value)))
        .collect()
    }
}

// What a project may spend: budgets on meters, and API request rates.
#[derive(Args)]
struct SpendArgs {
    // A budget such as `vcpu_seconds=36000/day` or `instance_seconds=86400/month:stop`;
    // the budgets given replace those already set.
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

    // Labels every placement in a project must match.
    #[arg(long = "placement", value_parser = daemon::label)]
    placement: Vec<(String, String)>,

    #[arg(long)]
    clear_placement: bool,

    // The worker taints a project's instances may tolerate: `any`, `none`,
    // or KEY=VALUE pairs separated by commas, which every instance then
    // tolerates.
    #[arg(long)]
    tolerations: Option<Tolerations>,

    // Where the project's issuers may connect: `any`, `public`, or
    // HOST:PORT; repeat for several. Replaces the current list.
    #[arg(long = "issuer-destination")]
    issuer_destinations: Vec<String>,

    #[arg(long, conflicts_with = "issuer_destinations")]
    clear_issuer_destinations: bool,
}

impl PolicyArgs {
    fn update(self) -> Result<PolicyUpdate> {
        let host_ports = self
            .host_ports
            .map(|range| match range.as_str() {
                "none" => Ok(None),
                range => range.parse::<PortRange>().map(Some),
            })
            .transpose()?;
        let placement = if self.clear_placement {
            Some(Labels::default())
        } else if self.placement.is_empty() {
            None
        } else {
            Some(Labels::try_from(
                self.placement.into_iter().collect::<BTreeMap<_, _>>(),
            )?)
        };
        let issuer_destinations = (self.clear_issuer_destinations
            || !self.issuer_destinations.is_empty())
        .then(|| self.issuer_destinations.into_iter().collect());
        Ok(PolicyUpdate {
            runtimes: self.runtimes.map(|runtimes| runtimes.into_iter().collect()),
            gpus: self.gpus_allowed,
            host_ports,
            public_bind: self.public_bind,
            egress: self.egress,
            placement,
            tolerations: self.tolerations,
            issuer_destinations,
        })
    }
}

// Quota limits, budgets, rates, and ceilings to change.
#[derive(Args)]
pub(crate) struct LimitArgs {
    #[command(flatten)]
    quota: QuotaArgs,

    // Clears a limit, such as `vcpus` or `memory_mib`; a cleared count limit,
    // such as `networks`, returns to its default share.
    #[arg(long = "unset")]
    unset: Vec<Limit>,

    #[command(flatten)]
    spend: SpendArgs,

    // The largest single object, as `CEILING=VALUE`, such as
    // `script_cpu_ms=50`; `CEILING` alone clears it.
    #[arg(long = "ceiling", value_parser = profile::parse_setting)]
    ceilings: Vec<(Ceiling, Option<u64>)>,
}

impl LimitArgs {
    pub(crate) fn update(self) -> LimitsUpdate {
        let mut limits: Vec<(Limit, Option<u64>)> = self
            .quota
            .limits()
            .into_iter()
            .map(|(limit, value)| (limit, Some(value)))
            .collect();
        limits.extend(self.unset.into_iter().map(|limit| (limit, None)));
        LimitsUpdate {
            limits,
            budgets: self.spend.budgets(),
            requests_per_minute: self.spend.requests_per_minute.map(|rate| rate.0),
            token_requests_per_minute: self.spend.token_requests_per_minute.map(|rate| rate.0),
            ceilings: self.ceilings,
        }
    }
}

// The profiles of one owner: a project, whose children take them, or the
// cluster, whose top-level projects do.
#[derive(Args)]
pub(crate) struct ProfileArgs {
    // The project that owns the profiles, by path from the caller's own;
    // the caller's own project, or the cluster for root, when left out.
    #[arg(long, global = true)]
    owner: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    // Lists the profiles and how many child projects use each.
    Ls,

    Inspect {
        name: String,
    },

    // Creates a profile from `default` as Capsid ships it, or changes one;
    // every project that uses it gets the change at once.
    Set {
        name: String,

        #[command(flatten)]
        limits: Box<LimitArgs>,

        #[command(flatten)]
        policy: Box<PolicyArgs>,

        // What an object that leaves a value out gets, as `CEILING=VALUE`,
        // such as `script_cpu_ms=10`; `CEILING` alone clears it.
        #[arg(long = "default", value_parser = profile::parse_setting)]
        defaults: Vec<(Ceiling, Option<u64>)>,
    },

    // Removes a profile that no project uses.
    Rm {
        name: String,
    },
}

pub(crate) async fn run(args: ProfileArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let owned = |path: String| owned(path, args.owner.as_deref());
    match args.command {
        Command::Ls => {
            let list: ProfileList = client.get(&owned(route::PROFILES.to_owned())).await?;
            output::describe(json, &list)?;
        }
        Command::Inspect { name } => {
            let profile: Profile = client.get(&owned(route::profile(name))).await?;
            output::describe(json, &profile)?;
        }
        Command::Set {
            name,
            limits,
            policy,
            defaults,
        } => {
            let update = ProfileUpdate {
                limits: limits.update(),
                policy: policy.update()?,
                defaults,
            };
            let profile: Profile = client.post(&owned(route::profile(name)), &update).await?;
            output::describe(json, &profile)?;
        }
        Command::Rm { name } => {
            let profile: Profile = client
                .post(&owned(route::profile_remove(name)), &serde_json::json!({}))
                .await?;
            output::describe(json, &profile)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// A profile or role route for an owner other than the caller's own project.
pub(crate) fn owned(path: String, owner: Option<&str>) -> String {
    match owner {
        Some(owner) => format!("{path}?owner={}", route::project_target(owner)),
        None => path,
    }
}
