pub(crate) mod parse;

use std::{ffi::OsString, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{NodeId, RequestId, Selector, cluster::Labels, placement::Rules};
use clap::{Args, Parser, Subcommand};

use crate::{
    access, activity, api, bucket, build, bundle, ca, certificate, checkpoint, cluster, context,
    daemon, dataset, dev, doctor, durable, egress, events, fault, function, hook, identity, image,
    install, instance, issuer, job_group, keyring, kind, kms, ledger, limits, log_sink, mcp, node,
    oidc, output::Output, peer, pending, pool, price, private_network, profile, project, proxy,
    recovery, registry, route, script, secret, service, session, sign_in, ssh, token, top, usage,
    volume, workload, workspace,
};

const CONCEPTS: &str = "\
Commands are listed by concept:
  Sandboxes            run ps inspect attempts logs result exec cp fs forward start stop
                       cancel rm move moves checkpoint restore
  Jobs and services    deploy workload scale function job-group events fault
  Images               image pull commit build pool bundle
  Repositories         dev
  Resources            volume dataset bucket network route key certificate secret kms ca issuer
                       keyring identity egress workspace ledger hook kind object log-sink
  Hosts and clusters   install uninstall up daemon context ssh node worker proxy cluster
                       peer recovery top pending doctor version
  People               login logout whoami session oidc token access role
  Agents               mcp api";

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

    #[arg(
        long,
        global = true,
        env = "CAPSID_PROJECT",
        conflicts_with = "all_projects",
        help = "The project a command acts in, by ID or by path from the caller's own project, such as `acme/shop`"
    )]
    pub(crate) project: Option<String>,

    #[arg(
        long,
        global = true,
        help = "List and inspect across every project, or for a token of a project, across that project and every project below it"
    )]
    pub(crate) all_projects: bool,

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    #[command(flatten)]
    Connected(DaemonCommands),

    #[command(
        subcommand,
        about = "The cluster's keyring, which seals every secret value: its seals, unsealing, and rotation"
    )]
    Keyring(keyring::Command),

    #[command(
        about = "Set up this host from an unpacked release: its packages, the seal file, and capsid.service, which it starts"
    )]
    Install(install::InstallArgs),

    #[command(
        about = "Stop Capsid on this host, and with --purge remove its sandboxes, state, and releases"
    )]
    Uninstall(install::UninstallArgs),

    Up(service::UpArgs),

    Daemon(Box<daemon::DaemonArgs>),

    #[command(subcommand)]
    Context(context::Command),

    #[command(
        about = "Sign in through a cluster's or project's OpenID Connect provider, with the code it shows at your provider"
    )]
    Login(sign_in::LoginArgs),

    #[command(about = "End the selected context's session and forget its bearer")]
    Logout,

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

// Commands that act through a daemon's API, locally or through a context.
#[derive(Subcommand)]
pub(crate) enum DaemonCommands {
    #[command(flatten)]
    Instance(instance::Command),

    #[command(flatten)]
    Checkpoint(checkpoint::Command),

    #[command(flatten)]
    Workload(workload::Command),

    #[command(subcommand)]
    JobGroup(job_group::Command),

    #[command(subcommand, about = "Functions that run each call in a sandbox")]
    Function(function::Command),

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

    #[command(
        about = "Build a Dockerfile with BuildKit in a sandbox of the project and import the result as an image"
    )]
    Build(build::BuildArgs),

    #[command(
        subcommand,
        about = "Versioned files, such as model weights, that many sandboxes read"
    )]
    Dataset(dataset::Command),

    #[command(
        subcommand,
        about = "Run a repository's code from its capsid.toml: environments, snapshots, runs, and instances"
    )]
    Dev(dev::Command),

    #[command(
        subcommand,
        about = "Named objects that sandboxes, scripts, and the CLI put and get"
    )]
    Bucket(bucket::Command),

    #[command(subcommand)]
    Network(private_network::Command),

    #[command(subcommand)]
    Ledger(ledger::Command),

    #[command(
        subcommand,
        about = "Faults injected into a project's instances, calls, and ledgers, to test it"
    )]
    Fault(fault::Command),

    #[command(subcommand)]
    Secret(secret::Command),

    #[command(
        subcommand,
        about = "Keys that encrypt and sign on the leader without leaving it"
    )]
    Kms(kms::Command),

    #[command(
        subcommand,
        about = "Certificate authorities of a project, for TLS between its services and SSH logins"
    )]
    Ca(ca::Command),

    #[command(
        subcommand,
        about = "Database credentials made for each attempt and dropped when it ends"
    )]
    Issuer(issuer::Command),

    #[command(subcommand, about = "Routes from host names to services and functions")]
    Route(route::Command),

    #[command(about = "Opens a page behind a route for people in the browser")]
    Open(route::OpenArgs),

    #[command(subcommand, about = "API keys for the callers of a project's routes")]
    Key(route::KeyCommand),

    #[command(
        subcommand,
        about = "Certificates that edges serve for route hosts, from the cluster's ACME CA"
    )]
    Certificate(certificate::Command),

    #[command(
        subcommand,
        about = "Admission hooks: scripts or HTTPS endpoints that may refuse or change each deploy, create, and run"
    )]
    Hook(hook::Command),

    #[command(
        subcommand,
        about = "Kinds that a project declares, with a schema and the script that reconciles their objects"
    )]
    Kind(kind::Command),

    #[command(
        subcommand,
        about = "Objects of the kinds that this project or a project above declares"
    )]
    Object(kind::ObjectCommand),

    #[command(
        subcommand,
        about = "Workload identity: the keys that sign each attempt's tokens and certificates, and the documents verifiers read"
    )]
    Identity(identity::Command),

    #[command(
        subcommand,
        about = "Where the logs of a project are sent, as OTLP over HTTP"
    )]
    LogSink(log_sink::Command),

    #[command(subcommand)]
    Registry(registry::Command),

    #[command(subcommand)]
    Egress(egress::Command),

    #[command(subcommand)]
    Workspace(workspace::Command),

    #[command(subcommand)]
    Project(Box<project::Command>),

    #[command(
        about = "What a provider sells: quota, policy, and ceilings that projects take; the profiles belong to a project, whose children take them, or to the cluster, whose top-level projects do"
    )]
    Profile(Box<profile::ProfileArgs>),

    #[command(subcommand)]
    Token(token::Command),

    #[command(about = "OpenID Connect providers that people sign in through")]
    Oidc(oidc::OidcArgs),

    #[command(subcommand, about = "The sessions of people who signed in")]
    Session(sign_in::Command),

    #[command(
        subcommand,
        about = "Grant and revoke roles on objects, and list who holds them"
    )]
    Access(access::Command),

    #[command(
        about = "The roles of one owner: a project, whose subtree grants them, or the cluster"
    )]
    Role(access::RoleArgs),

    Whoami,

    #[command(
        about = "Mutating API requests in the selected project, or with --all-projects in every project: who sent them, to which route, and how they ended"
    )]
    Activity(activity::ActivityArgs),

    #[command(
        about = "Changes to instances, workloads, job runs, pending runs, volumes, durable sandboxes, and job groups, in commit order; --follow keeps printing them as they happen"
    )]
    Events(events::EventsArgs),

    #[command(
        about = "Serve the daemon's API on a private local socket until standard input ends, for SDKs"
    )]
    Api,

    #[command(
        about = "Serve sandboxes, their files, and checkpoints as MCP tools on standard input and output, for an agent"
    )]
    Mcp,

    Top(top::TopArgs),

    #[command(about = "List what waits for room on a worker, in the order in which it starts")]
    Pending,

    #[command(about = "Show the limits of this daemon's cluster")]
    Limits,

    #[command(about = "What the selected project used, or every project with --all-projects")]
    Usage(usage::UsageArgs),

    #[command(
        subcommand,
        about = "What projects pay for what they use, in a currency of your own"
    )]
    Price(price::Command),
}

impl DaemonCommands {
    pub(crate) async fn run(
        self,
        client: &Client,
        target: session::Target<'_>,
        output: Output,
    ) -> Result<ExitCode> {
        match self {
            Self::Instance(command) => instance::run(command, client, output).await,
            Self::Checkpoint(command) => checkpoint::run(command, client, output).await,
            Self::Workload(command) => workload::run(command, client, output).await,
            Self::JobGroup(command) => job_group::run(command, client, output).await,
            Self::Function(command) => function::run(command, client, output).await,
            Self::Pool(command) => pool::run(command, client, output).await,
            Self::Durable(command) => durable::run(command, client, output).await,
            Self::Script(command) => script::run(command, client, output).await,
            Self::Image(command) => image::run(command, client, output).await,
            Self::Volume(command) => volume::run(command, client, output).await,
            Self::Bundle(command) => bundle::run(command, client, output).await,
            Self::Build(args) => build::run(args, client, output).await,
            Self::Network(command) => private_network::run(command, client, output).await,
            Self::Dataset(command) => dataset::run(command, client, output).await,
            Self::Dev(command) => dev::run(command, client, output).await,
            Self::Bucket(command) => bucket::run(command, client, output).await,
            Self::Ledger(command) => ledger::run(command, client, output).await,
            Self::Fault(command) => fault::run(command, client, output).await,
            Self::Secret(command) => secret::run(command, client, output).await,
            Self::Kms(command) => kms::run(command, client, output).await,
            Self::Ca(command) => ca::run(command, client, output).await,
            Self::Issuer(command) => issuer::run(command, client, output).await,
            Self::Route(command) => route::run(command, client, output).await,
            Self::Open(args) => route::open(args, client, output).await,
            Self::Key(command) => route::run_key(command, client, output).await,
            Self::Certificate(command) => certificate::run(command, client, output).await,
            Self::Hook(command) => hook::run(command, client, output).await,
            Self::Kind(command) => kind::run(command, client, output).await,
            Self::Object(command) => kind::run_object(command, client, output).await,
            Self::Identity(command) => identity::run(command, client, output).await,
            Self::LogSink(command) => log_sink::run(command, client, output).await,
            Self::Registry(command) => registry::run(command, client, output).await,
            Self::Egress(command) => egress::run(command, client, output).await,
            Self::Workspace(command) => workspace::run(command, client, output).await,
            Self::Project(command) => project::run(*command, client, output).await,
            Self::Profile(args) => profile::run(*args, client, output).await,
            Self::Token(command) => token::run(command, client, output).await,
            Self::Oidc(args) => oidc::run(args, client, output).await,
            Self::Session(command) => sign_in::run(command, client, output).await,
            Self::Access(command) => access::run(command, client, output).await,
            Self::Role(args) => access::run_role(args, client, output).await,
            Self::Whoami => {
                let kept = context::kept_credentials(target.context, target.socket);
                token::whoami(client, kept.as_deref(), output).await
            }
            Self::Activity(args) => activity::run(args, client, output).await,
            Self::Events(args) => events::run(args, client, output).await,
            Self::Api => api::run(client.clone()).await,
            Self::Mcp => mcp::run(client).await,
            Self::Top(args) => top::run(args, client, output).await,
            Self::Pending => pending::run(client, output).await,
            Self::Limits => limits::run(client, output).await,
            Self::Usage(args) => usage::run(args, client, output).await,
            Self::Price(command) => price::run(command, client, output).await,
        }
    }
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

    // A context's endpoint, never a socket.
    Context,

    Daemon,
}

impl Scope {
    fn accepts_context(self) -> bool {
        matches!(self, Self::Context | Self::Daemon)
    }

    fn accepts_socket(self) -> bool {
        matches!(self, Self::LocalSocket | Self::Daemon)
    }
}

impl Commands {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Connected(_) => Scope::Daemon,
            Self::Cluster(command) => command.scope(),
            Self::Keyring(command) => command.scope(),
            Self::Node(command) => command.scope(),
            Self::Up(_) | Self::Daemon(_) | Self::Transport(_) => Scope::LocalSocket,
            Self::Ssh(_) | Self::Login(_) | Self::Logout => Scope::Context,
            Self::Context(_)
            | Self::Worker(_)
            | Self::Proxy(_)
            | Self::Peer(_)
            | Self::Recovery(_)
            | Self::Doctor(_)
            | Self::Install(_)
            | Self::Uninstall(_)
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

// Which workers an instance may start on.
#[derive(Args)]
pub(crate) struct PlacementArgs {
    #[arg(long, help = "The worker it runs on, from capsid cluster nodes")]
    pub(crate) node: Option<NodeId>,

    #[arg(
        long = "label",
        value_parser = parse::label,
        help = "Only a worker with this label, as KEY=VALUE; repeat for several"
    )]
    pub(crate) labels: Vec<(String, String)>,

    #[arg(
        long = "tolerate",
        value_parser = parse::label,
        help = "A worker taint, as KEY=VALUE, that the instance tolerates"
    )]
    pub(crate) tolerate: Vec<(String, String)>,
}

impl PlacementArgs {
    pub(crate) fn is_empty(&self) -> bool {
        self.node.is_none() && self.labels.is_empty() && self.tolerate.is_empty()
    }

    pub(crate) fn rules(self) -> Result<Rules> {
        self.over(Rules::default())
    }

    // Each flag replaces what a definition says about the same rule.
    pub(crate) fn over(self, mut rules: Rules) -> Result<Rules> {
        if self.node.is_some() {
            rules.node = self.node;
        }

        if !self.labels.is_empty() {
            rules.labels = Labels::from_pairs(self.labels)?;
        }

        if !self.tolerate.is_empty() {
            rules.tolerate = Labels::from_pairs(self.tolerate)?;
        }
        Ok(rules)
    }
}

impl RequestArgs {
    // Announce the identity on stderr so an interrupted command can be retried
    // with the same request.
    pub(crate) fn announce(self, what: &str, output: Output) -> RequestId {
        self.announce_with(what, "", output)
    }

    pub(crate) fn announce_with(self, what: &str, details: &str, output: Output) -> RequestId {
        let id = self.resolve();
        output.announce(what, id, details);
        id
    }

    pub(crate) fn resolve(self) -> RequestId {
        self.request_id.unwrap_or_else(RequestId::new)
    }
}

#[derive(Args)]
pub(crate) struct StateDirArgs {
    #[arg(long)]
    pub(crate) state_dir: StateRoot,
}

#[derive(Args)]
pub(crate) struct TargetArgs {
    pub(crate) target: Selector,
}

// Whether the command line asks for JSON, read before clap parses it; what
// follows `--` belongs to the command a sandbox runs.
pub(crate) fn json_requested(arguments: impl IntoIterator<Item = OsString>) -> bool {
    arguments
        .into_iter()
        .take_while(|argument| argument != "--")
        .any(|argument| argument == "--json")
}

#[cfg(test)]
mod tests {
    use std::iter;

    use capsid_core::testing::Result;
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn test_command_tree_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn test_json_is_found_before_clap_and_not_after_the_separator() {
        let arguments = |line: &str| line.split(' ').map(OsString::from).collect::<Vec<_>>();
        assert!(json_requested(arguments("ps --json --bogus")));
        assert!(json_requested(arguments("--json exec box -- ls")));
        assert!(!json_requested(arguments("exec box -- tool --json")));
        assert!(!json_requested(arguments("ps")));
    }

    // Clap doesn't refuse a subcommand argument with a global one's ID; the
    // two then share one value and fail to downcast when a command runs.
    #[test]
    fn test_no_argument_reuses_a_global_id() {
        fn walk(
            command: &clap::Command,
            globals: &[String],
            path: &str,
            clashes: &mut Vec<String>,
        ) {
            for argument in command.get_arguments() {
                if globals.iter().any(|id| id == argument.get_id().as_str()) {
                    clashes.push(format!("{path} {}", argument.get_id()));
                }
            }
            for sub in command.get_subcommands() {
                walk(sub, globals, &format!("{path} {}", sub.get_name()), clashes);
            }
        }

        let root = Cli::command();
        let globals: Vec<String> = root
            .get_arguments()
            .filter(|argument| argument.is_global_set())
            .map(|argument| argument.get_id().to_string())
            .collect();
        let mut clashes = Vec::new();
        for sub in root.get_subcommands() {
            walk(sub, &globals, sub.get_name(), &mut clashes);
        }
        assert!(clashes.is_empty(), "{clashes:?}");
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
    fn test_ledger_commands_parse() -> Result {
        for args in [
            &[
                "create",
                "events",
                "--max-size",
                "64MiB",
                "--spread",
                "zone",
            ][..],
            &[
                "append",
                "events",
                "--lines",
                "--expect-next",
                "6",
                "--epoch",
                "2",
            ],
            &["read", "events", "--from", "5", "--limit", "10", "--follow"],
            &["tail", "events", "--linearizable"],
            &["claim", "events", "--expect-next", "9"],
            &["release", "events", "--epoch", "2"],
            &["trim", "events", "--through", "8", "--epoch", "2"],
            &["snapshot", "put", "events", "--index", "8", "state.bin"],
            &[
                "snapshot",
                "get",
                "events",
                "--index",
                "8",
                "-o",
                "state.bin",
            ],
        ] {
            Cli::try_parse_from(
                iter::once("capsid")
                    .chain(["ledger"])
                    .chain(args.iter().copied()),
            )?;
        }
        assert!(Cli::try_parse_from(["capsid", "ledger", "release", "events"]).is_err());
        assert!(Cli::try_parse_from(["capsid", "ledger", "trim", "events"]).is_err());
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
            Cli::try_parse_from(iter::once(&"capsid").chain(args))?;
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
