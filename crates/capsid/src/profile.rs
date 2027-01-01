use std::{process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    Name, Runtime,
    api::route,
    cluster::Labels,
    edge::Hosts,
    gpu,
    placement::Tolerations,
    profile::{self, Ceiling, LimitsUpdate, PolicyUpdate, Profile, ProfileList, ProfileUpdate},
    project::{Budget, EgressMode, Limit, PortRange, parse_mib},
    standby::Standby,
};
use clap::{Args, Subcommand};

use crate::{
    cli::parse::{self, Rate},
    conversion::to_u32,
    output::{Output, Table},
};

#[derive(Args)]
struct QuotaArgs {
    #[arg(long)]
    vcpus: Option<u64>,

    #[arg(long, value_parser = parse_mib)]
    memory: Option<u64>,

    #[arg(
        long,
        value_name = "COUNT|KIND=COUNT",
        help = "GPUs in all, or of one kind, such as `h100-80gb=4`; repeat for several, and `none` as the count clears one"
    )]
    gpus: Vec<gpu::Limit>,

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

    #[arg(long, help = "The shards of its ledgers together")]
    ledger_shards: Option<u64>,

    #[arg(long)]
    buckets: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What buckets hold together, such as 500GiB"
    )]
    bucket_size: Option<u64>,

    #[arg(long)]
    secrets: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What images hold together, equal layers of a project once, such as 200GiB"
    )]
    image_size: Option<u64>,

    #[arg(long)]
    datasets: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What datasets hold together, such as 2TiB"
    )]
    dataset_size: Option<u64>,

    #[arg(long)]
    routes: Option<u64>,

    #[arg(long)]
    api_keys: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What the logs of ended instances hold together, such as 64MiB; the oldest go first"
    )]
    logs: Option<u64>,

    #[arg(long)]
    pools: Option<u64>,

    #[arg(long)]
    functions: Option<u64>,

    #[arg(long)]
    durable_classes: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What the durables of its classes store together, such as 100GiB"
    )]
    durable_size: Option<u64>,

    #[arg(
        long,
        value_parser = parse_mib,
        value_name = "SIZE",
        help = "What its ledgers store together, snapshots included, such as 10GiB"
    )]
    ledger_size: Option<u64>,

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

    #[arg(long, help = "Projects below, counted through every level")]
    projects: Option<u64>,
}

impl QuotaArgs {
    fn limits(&self) -> Vec<(Limit, u64)> {
        [
            (Limit::Vcpus, self.vcpus),
            (Limit::MemoryMib, self.memory),
            (Limit::Instances, self.instances),
            (Limit::DiskMib, self.disk),
            (Limit::SnapshotMib, self.snapshots),
            (Limit::Sessions, self.sessions),
            (Limit::Networks, self.networks),
            (Limit::Routes, self.routes),
            (Limit::ApiKeys, self.api_keys),
            (Limit::Ledgers, self.ledgers),
            (Limit::LedgerShards, self.ledger_shards),
            (Limit::Buckets, self.buckets),
            (Limit::BucketMib, self.bucket_size),
            (Limit::Secrets, self.secrets),
            (Limit::ImageMib, self.image_size),
            (Limit::Datasets, self.datasets),
            (Limit::DatasetMib, self.dataset_size),
            (Limit::LogMib, self.logs),
            (Limit::Pools, self.pools),
            (Limit::Functions, self.functions),
            (Limit::DurableClasses, self.durable_classes),
            (Limit::DurableMib, self.durable_size),
            (Limit::LedgerMib, self.ledger_size),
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
    #[arg(
        long = "budget",
        help = "A budget such as `vcpu_seconds=36000/day` or `instance_seconds=86400/month:stop`; the budgets given replace those already set"
    )]
    budgets: Vec<Budget>,

    #[arg(long, conflicts_with = "budgets", help = "Remove every budget")]
    clear_budgets: bool,

    #[arg(long, value_parser = parse::rate, help = "API requests a minute each daemon serves the project, or `none`")]
    requests_per_minute: Option<Rate>,

    #[arg(long, value_parser = parse::rate, help = "API requests a minute each daemon serves each of the project's tokens, or `none`")]
    token_requests_per_minute: Option<Rate>,
}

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

#[derive(Args)]
pub(crate) struct PolicyArgs {
    #[arg(
        long,
        value_delimiter = ',',
        help = "Allowed runtimes, such as `firecracker` or `gvisor`"
    )]
    runtimes: Option<Vec<Runtime>>,

    #[arg(
        long,
        help = "The kinds of GPU that instances may ask for: `all`, `none`, or kinds with commas, such as `h100-80gb,l4-24gb`"
    )]
    gpu_kinds: Option<gpu::Kinds>,

    #[arg(
        long,
        value_delimiter = ',',
        help = "The runtimes in which an instance may have a GPU; `docker` shares the host's kernel with it"
    )]
    gpu_runtimes: Option<Vec<Runtime>>,

    #[arg(long, help = "An inclusive range such as 20000-20999, or `none`")]
    host_ports: Option<String>,

    #[arg(
        long,
        help = "Whether instances may publish on addresses other than loopback"
    )]
    public_bind: Option<bool>,

    #[arg(
        long,
        help = "The host names of a project's routes: `any`, `none`, or a domain such as apps.example, with the names below it"
    )]
    hosts: Option<Hosts>,

    #[arg(long, help = "Whether a route may be open to callers without a key")]
    public_routes: Option<bool>,

    #[arg(long, help = "The most egress that instances may have")]
    egress: Option<EgressMode>,

    #[arg(
        long,
        value_parser = parse_mib,
        help = "How much an instance may send, and how much receive, in a second, such as `64MiB`"
    )]
    network_speed: Option<u64>,

    #[arg(
        long,
        help = "The most standby a sandbox may ask for: `none`, `asleep`, or `always`"
    )]
    standby: Option<Standby>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "The shortest time between two saves of a sandbox with `--standby always`, such as 10m"
    )]
    standby_every: Option<Duration>,

    #[arg(long = "placement", value_parser = parse::label, help = "Labels every placement in a project must match")]
    placement: Vec<(String, String)>,

    #[arg(long, help = "Remove the placement rules")]
    clear_placement: bool,

    #[arg(
        long,
        help = "The worker taints a project's instances may tolerate: `any`, `none`, or KEY=VALUE pairs separated by commas, which every instance then tolerates"
    )]
    tolerations: Option<Tolerations>,

    #[arg(
        long = "destination",
        help = "Where Capsid may connect for the project, for database issuers and log sinks: `any`, `public`, or HOST:PORT; repeat for several. Replaces the current list"
    )]
    destinations: Vec<String>,

    #[arg(
        long,
        conflicts_with = "destinations",
        help = "Remove every destination"
    )]
    clear_destinations: bool,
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
            Some(Labels::from_pairs(self.placement)?)
        };
        let destinations = (self.clear_destinations || !self.destinations.is_empty())
            .then(|| self.destinations.into_iter().collect());
        Ok(PolicyUpdate {
            runtimes: self.runtimes.map(|runtimes| runtimes.into_iter().collect()),
            gpu_kinds: self.gpu_kinds,
            gpu_runtimes: self
                .gpu_runtimes
                .map(|runtimes| runtimes.into_iter().collect()),
            host_ports,
            public_bind: self.public_bind,
            hosts: self.hosts,
            public_routes: self.public_routes,
            egress: self.egress,
            network_mib: self
                .network_speed
                .map(|mib| to_u32(mib, "--network-speed"))
                .transpose()?,
            standby: self.standby,
            standby_every_ms: self.standby_every.map(millis),
            placement,
            tolerations: self.tolerations,
            destinations,
        })
    }
}

// Quota limits, budgets, rates, and ceilings to change.
#[derive(Args)]
pub(crate) struct LimitArgs {
    #[command(flatten)]
    quota: QuotaArgs,

    #[arg(
        long = "unset",
        help = "Clear a limit, such as `vcpus` or `memory_mib`; a cleared count limit, such as `networks`, returns to its default share"
    )]
    unset: Vec<Limit>,

    #[command(flatten)]
    spend: SpendArgs,

    #[arg(long = "ceiling", value_parser = profile::parse_setting, help = "The largest single object, as `CEILING=VALUE`, such as `script_cpu_ms=50`; `CEILING` alone clears it")]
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
        let mut gpu_kinds = Vec::new();
        for gpu::Limit { kind, count } in self.quota.gpus {
            match kind {
                Some(kind) => gpu_kinds.push((kind, count)),
                None => limits.push((Limit::Gpus, count.map(u64::from))),
            }
        }

        LimitsUpdate {
            limits,
            gpu_kinds,
            budgets: self.spend.budgets(),
            requests_per_minute: self.spend.requests_per_minute.map(|rate| rate.0),
            token_requests_per_minute: self.spend.token_requests_per_minute.map(|rate| rate.0),
            ceilings: self.ceilings,
        }
    }
}

#[derive(Args)]
pub(crate) struct ProfileArgs {
    #[arg(
        long,
        global = true,
        help = "The project that owns the profiles, by path from the caller's own; the caller's own project, or the cluster for root, when left out"
    )]
    owner: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "List the profiles and how many child projects use each")]
    Ls,

    #[command(about = "Show a profile")]
    Inspect { name: Name },

    #[command(
        about = "Create a profile, which starts with the values of a new cluster's `default`, or change one; every project that uses it gets the change at once"
    )]
    Put {
        name: Name,

        #[command(flatten)]
        limits: Box<LimitArgs>,

        #[command(flatten)]
        policy: Box<PolicyArgs>,

        #[arg(long = "default", value_parser = profile::parse_setting, help = "What an object that leaves a value out gets, as `CEILING=VALUE`, such as `script_cpu_ms=10`; `CEILING` alone clears it")]
        defaults: Vec<(Ceiling, Option<u64>)>,
    },

    #[command(about = "Remove a profile that no project uses")]
    Rm { name: Name },
}

pub(crate) async fn run(args: ProfileArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let owned = |path: String| owned(path, args.owner.as_deref());
    match args.command {
        Command::Ls => {
            let list: ProfileList = client.get(&owned(route::PROFILES.to_owned())).await?;
            let mut table = Table::new("NAME\tPROJECTS");
            for profile in &list.profiles {
                let projects = list
                    .projects
                    .get(profile.name.as_str())
                    .copied()
                    .unwrap_or_default();
                table.row(format_args!("{}\t{projects}", profile.name));
            }

            output.table(&list, table)?;
        }
        Command::Inspect { name } => {
            let profile: Profile = client.get(&owned(route::profile(name))).await?;
            output.describe(&profile)?;
        }
        Command::Put {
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
            output.line(&profile, &profile.name)?;
        }
        Command::Rm { name } => {
            let profile: Profile = client
                .post_empty(&owned(route::profile_remove(name)))
                .await?;
            output.line(&profile, &profile.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// A profile or role route for an owner other than the caller's own project.
pub(crate) fn owned(path: String, owner: Option<&str>) -> String {
    Query::new(path).with_some("owner", owner).into_path()
}
