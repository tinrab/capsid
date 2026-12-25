mod cluster;
mod down;
mod host;
mod operator;
mod plan;
mod probe;

use std::{
    fs::{self, File},
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::ErrorReport as _;
use capsid_error::{Error, Result};
use capsid_model::{
    NodeId,
    cluster::Role,
    cluster_file::{ClusterFile, Host, HostRole, MAX_FILE_BYTES},
    release::{FIRECRACKER, Release},
};
use clap::Args;
use futures_util::future::{join_all, try_join_all};
use serde::Serialize;
use tempfile::TempDir;
use tokio::fs::File as AsyncFile;
use zeroize::Zeroizing;

pub(crate) use crate::cluster_up::down::{DownArgs, down};
use crate::{
    cluster_up::{
        cluster::{Controllers, Stranded},
        host::Remote,
        plan::{Action, HostPlan},
        probe::Probe,
    },
    definition::read_text,
    install::{
        Installed,
        layout::{OPT, RELEASES, SEAL_FILE},
        release,
        request::{Join, Request, Seal},
        unit::unit_name,
    },
    output::Output,
    version::VERSION,
};

// Where a host keeps the program that receives a release, until it has.
const BOOTSTRAP: &str = "/opt/capsid/.bootstrap";

#[derive(Args)]
pub(crate) struct UpArgs {
    #[arg(help = "The cluster file, such as cluster.toml")]
    file: PathBuf,

    #[arg(long, help = "Print what would change, and change nothing")]
    plan: bool,

    #[arg(
        long,
        value_name = "ARCHIVE",
        help = "The release for hosts that don't have it, capsid-VERSION-x86_64-linux.tar.zst"
    )]
    release: Option<PathBuf>,

    #[arg(
        long,
        requires = "release",
        help = "Move a cluster on another release to this one: every daemon stops, then starts on it, while sandboxes keep running"
    )]
    upgrade: bool,

    #[arg(
        long,
        requires = "upgrade",
        help = "Upgrade although sandboxes sleep whose memory the new Firecracker can't restore"
    )]
    yes: bool,

    #[command(flatten)]
    ssh: SshConfig,
}

#[derive(Args)]
pub(crate) struct SshConfig {
    #[arg(
        long = "ssh-config",
        value_name = "FILE",
        help = "The ssh configuration to use instead of your own"
    )]
    config: Option<PathBuf>,
}

#[derive(Serialize)]
struct Report<'a> {
    cluster: &'a str,

    applied: bool,

    hosts: &'a [HostPlan],

    // Nodes of the cluster that no host of the file is.
    unlisted: Vec<NodeId>,

    stranded: Stranded,

    // The operator's context is new or changed.
    context_changed: bool,
}

// The hosts of a cluster file with their connections and what they answered,
// each in the file's order.
struct Hosts {
    file: ClusterFile,

    remotes: Vec<Remote>,

    probes: Vec<Probe>,

    // Holds the ssh connections for as long as they're used.
    _connections: TempDir,
}

pub(crate) async fn up(args: UpArgs, output: Output) -> Result<ExitCode> {
    let hosts = Hosts::reach(&args.file, args.ssh, output).await?;
    let mut plans = plan::plan(&hosts.file, &hosts.probes, args.upgrade)?;
    hosts.check_nodes(&mut plans).await?;
    let upgrades = plans.iter().any(|plan| plan.does(Action::Upgrade));
    let archive = if upgrades || !args.plan {
        Archive::open(&plans, args.release.as_deref())?
    } else {
        None
    };
    let stranded = match &archive {
        Some(archive) if upgrades => hosts.stranded(&archive.release, output).await?,
        _ => Stranded::default(),
    };
    if args.plan {
        return report(
            Report {
                applied: false,
                stranded,
                ..Report::of(&hosts, &plans)
            },
            output,
        );
    }

    if !stranded.sandboxes.is_empty() && !args.yes {
        return Err(Error::precondition_failed(format!(
            "nothing was changed: the new Firecracker can't wake the sandboxes that sleep now: {}; wake them with `capsid exec`, or pass --yes to lose their memory",
            stranded.sandboxes.join(", ")
        )));
    }

    if let Some(archive) = &archive {
        hosts.copy_release(&plans, archive, output).await?;
    }

    hosts.start(&plans).await?;
    if upgrades {
        hosts.upgrade(&plans, output).await?;
    }

    let mut nodes = hosts
        .install_controllers(&plans, hosts.controllers()?)
        .await?;
    let leader = nodes.controllers.leader().await?;
    hosts.install_workers(&plans, &leader, &mut nodes).await?;
    let members = cluster::nodes(&leader).await?;
    for (host, node) in hosts.file.hosts.iter().zip(&nodes.ids) {
        if let (HostRole::Worker, Some(node)) = (host.role, node) {
            cluster::check_worker(&members, *node, host)?;
        }
    }

    for (host, node) in hosts.file.hosts.iter().zip(&nodes.ids) {
        if let Some(node) = node
            && let Some(request) = cluster::mark_request(&members, *node, host)
        {
            cluster::mark(&leader, *node, &request).await?;
        }
    }

    cluster::configure(&hosts.file, &leader, &nodes.edges(&hosts.file)).await?;
    let unlisted = cluster::unlisted(&members, &nodes.ids);
    let context_changed = operator::keep_context(&hosts.file, &leader).await?;
    report(
        Report {
            applied: true,
            unlisted,
            context_changed,
            stranded,
            ..Report::of(&hosts, &plans)
        },
        output,
    )
}

impl<'a> Report<'a> {
    fn of(hosts: &'a Hosts, plans: &'a [HostPlan]) -> Self {
        Self {
            cluster: hosts.file.name.as_str(),
            applied: false,
            hosts: plans,
            unlisted: Vec::new(),
            stranded: Stranded::default(),
            context_changed: false,
        }
    }
}

fn report(report: Report<'_>, output: Output) -> Result<ExitCode> {
    let cluster = report.cluster;
    output.show(&report, |out| {
        plan::table(report.hosts).write(out)?;
        for name in &report.stranded.sandboxes {
            writeln!(out, "sandbox {name} sleeps in memory that the new Firecracker can't restore")?;
        }

        for checkpoint in &report.stranded.checkpoints {
            writeln!(out, "checkpoint {checkpoint} can't be restored by the new Firecracker")?;
        }

        for node in &report.unlisted {
            writeln!(
                out,
                "node {node} is in the cluster and not in the file; `capsid cluster drain` and `capsid cluster forget` remove it"
            )?;
        }

        if report.applied {
            writeln!(out, "cluster {cluster} is up; the context {cluster} is active")?;
        }
        Ok(())
    })?;
    Ok(ExitCode::SUCCESS)
}

fn read_file(path: &Path) -> Result<ClusterFile> {
    Ok(ClusterFile::parse(path, &read_text(path, MAX_FILE_BYTES)?)?)
}

// The release archive on this machine, with what a host needs before it can
// receive the rest.
struct Archive {
    path: PathBuf,

    release: Release,

    program: Vec<u8>,
}

impl Archive {
    // Opens the archive when a host needs the release, or an upgrade needs to
    // know what is in it.
    fn open(plans: &[HostPlan], archive: Option<&Path>) -> Result<Option<Self>> {
        let lacking: Vec<&str> = plans
            .iter()
            .filter(|plan| plan.does(Action::CopyRelease) || plan.does(Action::Upgrade))
            .map(|plan| plan.name.as_str())
            .collect();
        if lacking.is_empty() {
            return Ok(None);
        }

        let path = archive.ok_or_else(|| {
            Error::invalid(format!(
                "the release is missing on {}; name its archive with --release {}",
                lacking.join(", "),
                Release::archive_name(VERSION)
            ))
        })?;
        let (release, program) = release::program(File::open(path)?)?;
        plan::check_release(&release)?;
        Ok(Some(Self {
            path: path.to_owned(),
            release,
            program,
        }))
    }
}

// The members of the cluster as its hosts are installed.
struct Nodes {
    controllers: Controllers,

    // The node of each host, in the file's order.
    ids: Vec<Option<NodeId>>,
}

impl Nodes {
    fn edges(&self, file: &ClusterFile) -> Vec<NodeId> {
        file.hosts
            .iter()
            .zip(&self.ids)
            .filter(|(host, _)| host.edge)
            .filter_map(|(_, node)| *node)
            .collect()
    }
}

impl Hosts {
    // Logs in to every host and asks each what it has, before anything on any
    // of them changes.
    async fn reach(path: &Path, ssh: SshConfig, output: Output) -> Result<Self> {
        let file = read_file(path)?;
        let config = ssh.config.map(fs::canonicalize).transpose()?;
        let connections = tempfile::Builder::new().prefix("capsid-up-").tempdir()?;
        output.progress("asking the hosts what they have");
        let answers = join_all(file.hosts.iter().enumerate().map(async |(index, host)| {
            let remote = Remote::connect(host, config.clone(), &connections, index, output).await?;
            let probe = probe::probe(&remote).await?;
            Ok::<_, Error>((remote, probe))
        }))
        .await;
        let mut remotes = Vec::new();
        let mut probes = Vec::new();
        let mut failures = Vec::new();
        for answer in answers {
            match answer {
                Ok((remote, probe)) => {
                    remotes.push(remote);
                    probes.push(probe);
                }
                Err(error) => failures.push(error.report().to_string()),
            }
        }

        if !failures.is_empty() {
            return Err(Error::precondition_failed(format!(
                "nothing was changed:\n  {}",
                failures.join("\n  ")
            )));
        }
        Ok(Self {
            file,
            remotes,
            probes,
            _connections: connections,
        })
    }

    // Every host with its connection and what it answered.
    fn each(&self) -> impl Iterator<Item = (&Host, &Remote, &Probe)> {
        self.file
            .hosts
            .iter()
            .zip(&self.remotes)
            .zip(&self.probes)
            .map(|((host, remote), probe)| (host, remote, probe))
    }

    // Starts the daemons that are only stopped, all at once: controllers need
    // a majority of each other before any of them answers for the cluster.
    async fn start(&self, plans: &[HostPlan]) -> Result<()> {
        try_join_all(
            plans
                .iter()
                .zip(self.each())
                .filter(|(plan, (_, _, probe))| {
                    probe.joined.is_some()
                        && probe.unit_digest.is_some()
                        && !probe.active
                        && !plan.does(Action::Upgrade)
                })
                .map(|(plan, (_, remote, _))| async {
                    remote
                        .run(&[
                            "systemctl",
                            "enable",
                            "--now",
                            "--quiet",
                            unit_name(plan.role),
                        ])
                        .await
                }),
        )
        .await?;
        Ok(())
    }

    // Whether the controllers of the cluster all run, so that one leads.
    fn answers(&self) -> bool {
        let mut members = self
            .each()
            .filter(|(host, _, probe)| {
                host.role == HostRole::Controller && probe.joined == Some(HostRole::Controller)
            })
            .peekable();
        members.peek().is_some() && members.all(|(_, _, probe)| probe.active)
    }

    // Refuses workers that the cluster doesn't know, before anything changes,
    // and adds to the plans which nodes get other labels or taints. While a
    // controller is stopped, both happen only at the end of `up`.
    async fn check_nodes(&self, plans: &mut [HostPlan]) -> Result<()> {
        if !self.answers() {
            return Ok(());
        }

        let controllers = self.controllers()?;
        let members = cluster::nodes(&controllers.leader().await?).await?;
        for ((host, _, probe), plan) in self.each().zip(plans) {
            let node = match probe.joined {
                None => None,
                Some(HostRole::Controller) => controllers.node(host.name.as_str()).await?,
                Some(HostRole::Worker) => probe.record.as_ref().and_then(|record| record.node),
            };
            let Some(node) = node else {
                continue;
            };
            if host.role == HostRole::Worker {
                cluster::check_worker(&members, node, host)?;
            }

            if cluster::mark_request(&members, node, host).is_some() {
                plan.actions.push(Action::Mark);
            }
        }
        Ok(())
    }

    // What the cluster would lose to another Firecracker.
    async fn stranded(&self, release: &Release, output: Output) -> Result<Stranded> {
        // An upgrade that was cut off stopped them, after it asked.
        if !self.answers() {
            output.progress(
                "a controller is stopped, so the cluster can't say which sandboxes sleep in memory that the new Firecracker can't restore",
            );
            return Ok(Stranded::default());
        }

        let Some(firecracker) = release.files.get(FIRECRACKER) else {
            return Ok(Stranded::default());
        };
        let leader = self.controllers()?.leader().await?;
        cluster::stranded(&leader, &firecracker.digest).await
    }

    // Moves the hosts of another release to this one. Two releases never run
    // at once: every daemon stops before the first starts again. Controllers
    // start together, since they need a majority of each other.
    async fn upgrade(&self, plans: &[HostPlan], output: Output) -> Result<()> {
        let of = |role: HostRole| {
            plans
                .iter()
                .zip(&self.remotes)
                .filter(move |(plan, _)| plan.role == role && plan.does(Action::Upgrade))
        };
        output.progress("stopping the daemons");
        for role in [HostRole::Worker, HostRole::Controller] {
            try_join_all(of(role).map(|(_, remote)| async move {
                remote.run(&["systemctl", "stop", unit_name(role)]).await
            }))
            .await?;
        }

        for role in [HostRole::Controller, HostRole::Worker] {
            try_join_all(of(role).map(|(plan, remote)| async move {
                install(remote, &Request::upgrade(plan.setup.clone())).await
            }))
            .await?;
        }
        Ok(())
    }

    // The controllers that belong to the cluster already.
    fn controllers(&self) -> Result<Controllers> {
        let mut controllers = Controllers::default();
        for (host, remote, probe) in self.each() {
            if host.role == HostRole::Controller && probe.joined == Some(HostRole::Controller) {
                controllers.add(remote)?;
            }
        }
        Ok(controllers)
    }

    async fn copy_release(
        &self,
        plans: &[HostPlan],
        archive: &Archive,
        output: Output,
    ) -> Result<()> {
        for (plan, remote) in plans.iter().zip(&self.remotes) {
            if !plan.does(Action::CopyRelease) {
                continue;
            }

            output.progress(format_args!("copying the release to {}", plan.name));
            let place = format!("mkdir -p {OPT} && cat > {BOOTSTRAP} && chmod 755 {BOOTSTRAP}");
            remote
                .feed(&["sh", "-c", &place], &mut archive.program.as_slice())
                .await?;
            let mut contents = AsyncFile::open(&archive.path).await?;
            remote
                .feed(&[BOOTSTRAP, "install", "--receive"], &mut contents)
                .await?;
            remote.run(&["rm", "-f", BOOTSTRAP]).await?;
        }
        Ok(())
    }

    // Installs the controllers one at a time, so that the ones that run keep
    // a majority: those of the cluster first, then the ones that join it.
    async fn install_controllers(
        &self,
        plans: &[HostPlan],
        controllers: Controllers,
    ) -> Result<Nodes> {
        let mut nodes = Nodes {
            controllers,
            ids: vec![None; plans.len()],
        };
        let order = |joins: bool| {
            plans.iter().enumerate().filter(move |(_, plan)| {
                plan.role == HostRole::Controller && plan.does(Action::Join) == joins
            })
        };
        for (index, plan) in order(false).chain(order(true)) {
            let host = &self.file.hosts[index];
            let remote = &self.remotes[index];
            if plan.installs() {
                let mut request = Request::new(plan.setup.clone());
                if plan.does(Action::Join) {
                    let leader = nodes.controllers.leader().await?;
                    if plan.setup.seal_file {
                        request.seal = Some(self.seal(plans).await?);
                    }

                    request.join = Some(Join {
                        grant: cluster::grant(&leader, Role::Controller, host).await?,
                        endpoint: Some(host.cluster_endpoint()),
                        replaces: self.probes[index].replaced,
                    });
                }

                install(remote, &request).await?;
            }

            if plan.does(Action::StartCluster) {
                cluster::initialize(&remote.client()?, host.cluster_endpoint()).await?;
            }

            if self.probes[index].joined.is_none() {
                nodes.controllers.add(remote)?;
            }

            nodes.ids[index] = Some(nodes.controllers.settle(&remote.name).await?);
        }
        Ok(nodes)
    }

    // The key in the seal file of a controller of the cluster, which passes
    // through this program's memory only.
    async fn seal(&self, plans: &[HostPlan]) -> Result<Seal> {
        let (_, remote) = plans
            .iter()
            .zip(&self.remotes)
            .find(|(plan, _)| plan.role == HostRole::Controller && !plan.does(Action::Join))
            .ok_or_else(|| Error::internal("a cluster has no controller to take its key from"))?;
        Seal::create(remote.run(&["cat", SEAL_FILE]).await?)
    }

    async fn install_workers(
        &self,
        plans: &[HostPlan],
        leader: &Client,
        nodes: &mut Nodes,
    ) -> Result<()> {
        for (index, plan) in plans.iter().enumerate() {
            if plan.role != HostRole::Worker {
                continue;
            }

            nodes.ids[index] = self.probes[index]
                .record
                .as_ref()
                .and_then(|record| record.node);
            if !plan.installs() {
                continue;
            }

            let mut request = Request::new(plan.setup.clone());
            if plan.does(Action::Join) {
                request.join = Some(Join {
                    grant: cluster::grant(leader, Role::Worker, &self.file.hosts[index]).await?,
                    endpoint: None,
                    replaces: true,
                });
            }

            nodes.ids[index] = install(&self.remotes[index], &request).await?.node;
        }
        Ok(())
    }
}

async fn install(remote: &Remote, request: &Request) -> Result<Installed> {
    let body = Zeroizing::new(serde_json::to_vec(request)?);
    let program = format!("{RELEASES}/{VERSION}/bin/capsid");
    let answer = remote
        .feed(
            &[&program, "--json", "install", "--request"],
            &mut body.as_slice(),
        )
        .await?;
    serde_json::from_slice(&answer).map_err(|error| {
        Error::invalid(format!(
            "{}: can't read the answer of `capsid install`",
            remote.name
        ))
        .with_source(error)
    })
}

#[cfg(test)]
mod tests;
