use std::{ffi::OsString, path::PathBuf};

use capsid_error::{Error, Result};
use capsid_model::RequestId;
use clap::{Args, Parser, Subcommand};

use crate::{
    access, activity, bundle, checkpoint, cluster, context, daemon, doctor, durable, egress,
    events, hook, identity, image, instance, issuer, job_group, keyring, ledger, node, output,
    peer, pool, private_network, profile, project, proxy, recovery, registry, script, secret,
    service, ssh, token, usage, volume, workload, workspace,
};

const CONCEPTS: &str = "\
Commands are listed by concept:
  Sandboxes            run ps inspect attempts logs result exec cp forward start stop
                       cancel rm move moves checkpoint restore
  Jobs and services    deploy workload scale job-group events
  Images               image pull commit pool bundle
  Resources            volume network secret issuer keyring identity egress workspace
                       ledger hook
  Hosts and clusters   up daemon context ssh node worker proxy cluster peer recovery
                       doctor version";

#[derive(Parser)]
#[command(
    name = "capsid",
    version,
    about = "Run applications in microVMs",
    after_help = CONCEPTS
)]
pub(crate) struct Cli {
    #[arg(long, global = true, conflicts_with = "context")]
    pub(crate) socket: Option<PathBuf>,

    #[arg(long, global = true)]
    pub(crate) context: Option<String>,

    #[arg(long, global = true)]
    pub(crate) json: bool,

    // The project a command acts in, by ID or by path from the caller's own
    // project, such as `acme/shop`.
    #[arg(
        long,
        global = true,
        env = "CAPSID_PROJECT",
        conflicts_with = "all_projects"
    )]
    pub(crate) project: Option<String>,

    // Lists and inspects across every project, or for a token of a project,
    // across that project and every project below it.
    #[arg(long, global = true)]
    pub(crate) all_projects: bool,

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    #[command(flatten)]
    Instance(instance::Command),

    #[command(flatten)]
    Checkpoint(checkpoint::Command),

    #[command(flatten)]
    Workload(workload::Command),

    #[command(subcommand)]
    JobGroup(job_group::Command),

    #[command(subcommand)]
    Pool(pool::Command),

    #[command(subcommand)]
    Durable(durable::Command),

    #[command(subcommand)]
    Script(script::Command),

    #[command(flatten)]
    Image(image::Command),

    #[command(subcommand)]
    Volume(volume::Command),

    #[command(subcommand)]
    Bundle(bundle::Command),

    #[command(subcommand)]
    Network(private_network::Command),

    #[command(subcommand)]
    Ledger(ledger::Command),

    #[command(subcommand)]
    Secret(secret::Command),

    // Database credentials made for each attempt and dropped when it ends.
    #[command(subcommand)]
    Issuer(issuer::Command),

    // Admission hooks: scripts or HTTPS endpoints that may refuse or change
    // each deploy, create, and run.
    #[command(subcommand)]
    Hook(hook::Command),

    // The cluster's keyring, which seals every secret value: its seals,
    // unsealing, and rotation.
    #[command(subcommand)]
    Keyring(keyring::Command),

    // Workload identity: the keys that sign each attempt's tokens and
    // certificates, and the documents verifiers read.
    #[command(subcommand)]
    Identity(identity::Command),

    #[command(subcommand)]
    Registry(registry::Command),

    #[command(subcommand)]
    Egress(egress::Command),

    #[command(subcommand)]
    Workspace(workspace::Command),

    #[command(subcommand)]
    Project(Box<project::Command>),

    // What a provider sells: quota, policy, and ceilings that projects take.
    Profile(Box<profile::ProfileArgs>),

    #[command(subcommand)]
    Token(token::Command),

    // Grants and revokes roles on objects, and lists who holds them.
    #[command(subcommand)]
    Access(access::Command),

    Role(access::RoleArgs),

    Whoami,

    // Mutating API requests in the selected project, or with --all-projects
    // in every project: who sent them, to which route, and how they ended.
    Activity(activity::ActivityArgs),

    // Changes to instances, workloads, job runs, pending runs, volumes,
    // durable sandboxes, and job groups, in commit order; --follow keeps
    // printing them as they happen.
    Events(events::EventsArgs),

    Usage(usage::UsageArgs),

    Up(service::UpArgs),

    Daemon(Box<daemon::DaemonArgs>),

    #[command(subcommand)]
    Context(context::Command),

    Ssh(ssh::SshArgs),

    #[command(subcommand)]
    Node(node::Command),

    Worker(Box<daemon::WorkerArgs>),

    #[command(subcommand)]
    Proxy(proxy::Command),

    #[command(subcommand)]
    Cluster(cluster::Command),

    #[command(subcommand)]
    Peer(peer::Command),

    #[command(subcommand)]
    Recovery(recovery::Command),

    Doctor(doctor::DoctorArgs),

    Version,

    #[command(hide = true)]
    Transport(ssh::TransportArgs),

    #[command(name = capsid_task::SUBCOMMAND, hide = true)]
    Internal(InternalArgs),
}

#[derive(Args)]
pub(crate) struct InternalArgs {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub(crate) args: Vec<OsString>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
    Host,

    LocalSocket,

    Ssh,

    Daemon,
}

impl Scope {
    fn accepts_context(self) -> bool {
        matches!(self, Self::Ssh | Self::Daemon)
    }

    fn accepts_socket(self) -> bool {
        matches!(self, Self::LocalSocket | Self::Daemon)
    }
}

impl Commands {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Instance(_)
            | Self::Checkpoint(_)
            | Self::Workload(_)
            | Self::JobGroup(_)
            | Self::Pool(_)
            | Self::Durable(_)
            | Self::Script(_)
            | Self::Image(_)
            | Self::Volume(_)
            | Self::Bundle(_)
            | Self::Network(_)
            | Self::Ledger(_)
            | Self::Registry(_)
            | Self::Egress(_)
            | Self::Workspace(_)
            | Self::Project(_)
            | Self::Profile(_)
            | Self::Token(_)
            | Self::Access(_)
            | Self::Role(_)
            | Self::Whoami
            | Self::Activity(_)
            | Self::Events(_)
            | Self::Usage(_)
            | Self::Secret(_)
            | Self::Issuer(_)
            | Self::Hook(_)
            | Self::Identity(_) => Scope::Daemon,
            Self::Cluster(command) => command.scope(),
            Self::Keyring(command) => command.scope(),
            Self::Node(command) => command.scope(),
            Self::Up(_) | Self::Daemon(_) | Self::Transport(_) => Scope::LocalSocket,
            Self::Ssh(_) => Scope::Ssh,
            Self::Context(_)
            | Self::Worker(_)
            | Self::Proxy(_)
            | Self::Peer(_)
            | Self::Recovery(_)
            | Self::Doctor(_)
            | Self::Version
            | Self::Internal(_) => Scope::Host,
        }
    }
}

impl Cli {
    pub(crate) fn validate_target(&self) -> Result<()> {
        let scope = self.command.scope();
        if self.context.is_some() && !scope.accepts_context()
            || self.socket.is_some() && !scope.accepts_socket()
        {
            return Err(Error::invalid(
                "this command operates on the invoking host; remove unsupported --context or --socket flags",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Args)]
pub(crate) struct RequestArgs {
    #[arg(long)]
    request_id: Option<RequestId>,
}

impl RequestArgs {
    // Announce the identity on stderr so an interrupted command can be retried
    // with the same request.
    pub(crate) fn announce(self, what: &str, json: bool) -> RequestId {
        self.announce_with(what, "", json)
    }

    pub(crate) fn announce_with(self, what: &str, details: &str, json: bool) -> RequestId {
        let id = self.resolve();
        output::announce(what, id, details, json);
        id
    }

    pub(crate) fn resolve(self) -> RequestId {
        self.request_id.unwrap_or_else(RequestId::new)
    }
}

#[derive(Args)]
pub(crate) struct StateDirArgs {
    #[arg(long)]
    pub(crate) state_dir: PathBuf,
}

#[derive(Args)]
pub(crate) struct TargetArgs {
    pub(crate) target: String,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn test_command_tree_is_consistent() {
        Cli::command().debug_assert();
    }

    // Clap checks argument types only when it builds the values.
    #[test]
    fn test_profile_and_restriction_flags_parse() -> Result {
        for rate in ["5", "none"] {
            Cli::try_parse_from([
                "capsid",
                "profile",
                "set",
                "team",
                "--requests-per-minute",
                rate,
                "--token-requests-per-minute",
                rate,
                "--budget",
                "vcpu_seconds=3600/day:stop",
                "--ceiling",
                "script_cpu_ms=50",
                "--default",
                "script_cpu_ms=10",
            ])?;
        }
        Cli::try_parse_from(["capsid", "profile", "set", "team", "--clear-budgets"])?;
        Cli::try_parse_from([
            "capsid",
            "project",
            "restrict",
            "--vcpus",
            "4",
            "--ceiling",
            "instance_vcpus",
        ])?;
        assert!(
            Cli::try_parse_from(["capsid", "profile", "set", "team", "--ceiling", "cpu=1"])
                .is_err()
        );
        Cli::try_parse_from(["capsid", "project", "set", "team", "--profile", "pro"])?;
        Cli::try_parse_from(["capsid", "usage", "--since", "2h", "--by", "hour"])?;
        Cli::try_parse_from(["capsid", "usage", "export", "--after", "3600000"])?;
        Ok(())
    }

    #[test]
    fn test_project_rm_waits_only_for_a_purge() -> Result {
        Cli::try_parse_from(["capsid", "project", "rm", "team"])?;
        Cli::try_parse_from(["capsid", "project", "rm", "team", "--purge", "--wait"])?;
        assert!(Cli::try_parse_from(["capsid", "project", "rm", "team", "--wait"]).is_err());
        Ok(())
    }

    #[test]
    fn test_nested_project_commands_parse() -> Result {
        for args in [
            &[
                "project",
                "create",
                "x/acme",
                "--kind",
                "customer",
                "--profile",
                "small",
            ][..],
            &["project", "set", "x/acme", "--no-profile", "--kind", "team"],
            &["project", "ls", "--depth", "2"],
            &["profile", "--owner", "x", "set", "small", "--projects", "3"],
            &["profile", "ls", "--owner", "x/acme"],
            &[
                "role",
                "--owner",
                "x",
                "create",
                "reader",
                "--action",
                "instance.read",
            ],
            &["image", "share", "base", "--with", "cluster"],
            &["usage", "--by", "child"],
        ] {
            Cli::try_parse_from(["capsid"].iter().chain(args))?;
        }
        assert!(
            Cli::try_parse_from([
                "capsid",
                "project",
                "set",
                "x",
                "--profile",
                "a",
                "--no-profile"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from(["capsid", "image", "share", "base", "--with", "everyone"])
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn test_host_commands_refuse_a_daemon_selection() -> Result {
        let cli = Cli::try_parse_from(["capsid", "--socket", "/run/api.sock", "version"])?;
        assert!(cli.validate_target().is_err());
        let cli = Cli::try_parse_from(["capsid", "--socket", "/run/api.sock", "node", "inspect"])?;
        assert!(cli.validate_target().is_ok());
        let cli = Cli::try_parse_from(["capsid", "--context", "remote", "daemon"])?;
        assert!(cli.validate_target().is_err());
        let cli = Cli::try_parse_from(["capsid", "ps", "--json"])?;
        assert!(cli.json);
        Ok(())
    }
}
