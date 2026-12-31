mod args;
pub(crate) mod parse;

use std::{ffi::OsString, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::{Error, Result};
use clap::{Args, Parser, Subcommand};

use crate::{
    access, activity, api, blender, browser, bucket, build, bundle, ca, certificate, check,
    checkpoint, cluster, context, daemon, dataset, dev, doctor, durable, egress, events, fault,
    function, hook, identity, image, install, instance, issuer, job_group, keyring, kind, kms,
    ledger, limits, log_sink, mcp, node, oidc, output::Output, peer, pending, pool, price,
    private_network, profile, project, proxy, recovery, registry, route, script, secret, service,
    session, sign_in, sim, ssh, token, top, usage, volume, workload, workspace,
};

pub(crate) use crate::cli::args::{
    ConfirmArgs, MoveArgs, PlacementArgs, ProjectTarget, RequestArgs, StateDirArgs, TargetArgs,
    TimeoutArgs, WaitArgs,
};

const CONCEPTS: &str = "\
Commands are listed by concept:
  Sandboxes            run ps inspect attempts logs result exec cp fs forward screen start set
                       stop cancel rm move moves checkpoint restore fork
  Jobs and services    deploy workload scale function job-group pool durable script fault
  Images               image pull commit build bundle registry
  Repositories         dev
  Browsers             browser
  Blender              blender
  Resources            volume dataset bucket network route open key certificate secret kms ca
                       issuer keyring identity egress workspace ledger hook kind object log-sink
  Projects             project profile limits usage price activity events
  Hosts and clusters   install uninstall up daemon context ssh node worker proxy cluster
                       peer recovery top pending doctor version
  People               login logout whoami session oidc token access role
  Agents               mcp api
  Tests                check sim";

#[derive(Parser)]
#[command(
    name = "capsid",
    version,
    about = "Run applications in microVMs",
    after_help = CONCEPTS
)]
pub(crate) struct Cli {
    #[arg(
        long,
        global = true,
        conflicts_with = "context",
        help = "The socket of a daemon on this machine"
    )]
    pub(crate) socket: Option<PathBuf>,

    #[arg(
        long,
        global = true,
        help = "The context to use, from `capsid context ls`, instead of the active one"
    )]
    pub(crate) context: Option<String>,

    #[arg(long, global = true, help = "Print JSON, and errors as JSON too")]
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

    #[command(about = "Start this host's Capsid service and wait until it is ready")]
    Up(service::UpArgs),

    #[command(about = "Run the controller, with a worker on the same host")]
    Daemon(Box<daemon::DaemonArgs>),

    #[command(
        subcommand,
        about = "Contexts: the daemons and clusters this machine talks to"
    )]
    Context(context::Command),

    #[command(
        about = "Sign in through a cluster's or project's OpenID Connect provider, by entering a code at the provider"
    )]
    Login(sign_in::LoginArgs),

    #[command(about = "End the selected context's session and forget its bearer")]
    Logout,

    #[command(about = "Open a shell, or run a command, on a daemon's host over your own ssh")]
    Ssh(ssh::SshArgs),

    #[command(
        subcommand,
        about = "The cluster's workers, and this host's membership in a cluster"
    )]
    Node(node::Command),

    #[command(about = "Run a worker of a cluster this host joined")]
    Worker(Box<daemon::WorkerArgs>),

    #[command(
        subcommand,
        about = "Proxies on hosts of their own, which publish a service's ports and relay connections to workers"
    )]
    Proxy(proxy::Command),

    #[command(
        subcommand,
        about = "The cluster: its controllers, its members, and the hosts of a cluster file"
    )]
    Cluster(cluster::Command),

    #[command(
        subcommand,
        about = "A libp2p peer of its own, for programs that talk to other hosts"
    )]
    Peer(peer::Command),

    #[command(
        subcommand,
        about = "What a state directory still holds after a failure"
    )]
    Recovery(recovery::Command),

    #[command(
        subcommand,
        about = "Test whether a database keeps its promises while things fail"
    )]
    Check(check::Command),

    #[command(
        about = "Simulate a cluster on this machine, for the tests of programs that use the guest API: a real controller, with replicas that are processes here, or only sockets"
    )]
    Sim(sim::SimArgs),

    #[command(about = "Check whether this host can run Capsid")]
    Doctor(doctor::DoctorArgs),

    #[command(
        about = "Print the version of this binary, and with --json the formats it reads and writes"
    )]
    Version,

    #[command(name = capsid_sim::COMMAND, hide = true)]
    SimProgram(sim::ProgramArgs),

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

    #[command(
        subcommand,
        about = "Groups of jobs, of which a limited number run at once"
    )]
    JobGroup(job_group::Command),

    #[command(subcommand, about = "Functions that run each call in a sandbox")]
    Function(function::Command),

    #[command(
        subcommand,
        about = "Pools of sandboxes that wait, started, for a claim"
    )]
    Pool(pool::Command),

    #[command(
        subcommand,
        about = "Durables: sandboxes or script objects by key, each with storage of its own"
    )]
    Durable(durable::Command),

    #[command(
        subcommand,
        about = "JavaScript that answers requests, events, and schedules in the project's script host"
    )]
    Script(script::Command),

    #[command(flatten)]
    Image(image::Command),

    #[command(
        subcommand,
        about = "Named disks that outlive the instances that mount them"
    )]
    Volume(volume::Command),

    #[command(
        subcommand,
        about = "Directories of code, named by their contents, that sandboxes mount"
    )]
    Bundle(bundle::Command),

    #[command(about = "Build an image from a Dockerfile with BuildKit in a sandbox of the project")]
    Build(Box<build::BuildArgs>),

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
        about = "Blender in sandboxes, to build models and render without a window"
    )]
    Blender(blender::Command),

    #[command(
        subcommand,
        about = "Browsers in sandboxes, for agents and the people who watch them"
    )]
    Browser(browser::Command),

    #[command(
        subcommand,
        about = "Named objects that sandboxes, scripts, and the CLI put and get"
    )]
    Bucket(bucket::Command),

    #[command(
        subcommand,
        about = "Private networks, on which instances provide and call services"
    )]
    Network(private_network::Command),

    #[command(subcommand, about = "Replicated logs with one writer at a time")]
    Ledger(ledger::Command),

    #[command(
        subcommand,
        about = "Faults injected into a project's instances, calls, and ledgers, to test it"
    )]
    Fault(fault::Command),

    #[command(subcommand, about = "Secret values that instances bind by name")]
    Secret(secret::Command),

    #[command(
        subcommand,
        about = "Keys that encrypt and sign on the leader and are never shown"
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

    #[command(about = "Open a page behind a route for people in the browser")]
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

    #[command(subcommand, about = "Logins of the project at image registries")]
    Registry(registry::Command),

    #[command(
        subcommand,
        about = "Egress policies, and what sandboxes reached and were refused"
    )]
    Egress(egress::Command),

    #[command(
        subcommand,
        about = "Directories that several instances share, each attached to a path in the guest"
    )]
    Workspace(workspace::Command),

    #[command(
        subcommand,
        about = "Projects, which hold everything else and may hold projects"
    )]
    Project(Box<project::Command>),

    #[command(
        about = "Manage profiles: the quotas, policy, and ceilings of projects; a profile of the cluster is for top-level projects, and one of a project for the projects below it"
    )]
    Profile(Box<profile::ProfileArgs>),

    #[command(subcommand, about = "API tokens")]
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

    #[command(about = "Show who the daemon takes you for and what you may do")]
    Whoami,

    #[command(
        about = "List the mutating API requests in the selected project, or with --all-projects in every project: who sent them, to which route, and how they ended"
    )]
    Activity(activity::ActivityArgs),

    #[command(
        about = "List the changes to the records of the selected project, in commit order; --follow keeps printing them as they happen"
    )]
    Events(events::EventsArgs),

    #[command(
        about = "Serve the daemon's API on a private local socket until standard input ends, for SDKs"
    )]
    Api,

    #[command(
        about = "Serve sandboxes, browsers, files, and checkpoints as MCP tools on standard input and output, for an agent"
    )]
    Mcp(mcp::Settings),

    #[command(
        about = "Show the sandboxes on each worker and what they belong to, again and again until you stop it"
    )]
    Top(top::TopArgs),

    #[command(about = "List what waits for room on a worker, in the order in which it starts")]
    Pending,

    #[command(about = "Show the limits of this daemon's cluster")]
    Limits,

    #[command(about = "Show what the selected project used, or every project with --all-projects")]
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
            Self::Build(args) => build::run(*args, client, output).await,
            Self::Blender(command) => blender::run(command, client, output).await,
            Self::Browser(command) => browser::run(command, client, output).await,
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
            Self::Mcp(settings) => mcp::run(client, target, settings).await,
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
            Self::Check(command) => command.scope(),
            Self::Cluster(command) => command.scope(),
            Self::Keyring(command) => command.scope(),
            Self::Node(command) => command.scope(),
            Self::Up(_) | Self::Daemon(_) | Self::Transport(_) => Scope::LocalSocket,
            Self::Ssh(_) | Self::Login(_) | Self::Logout => Scope::Context,
            Self::Context(_)
            | Self::Worker(_)
            | Self::Proxy(_)
            | Self::Peer(_)
            | Self::Sim(_)
            | Self::Recovery(_)
            | Self::Doctor(_)
            | Self::Install(_)
            | Self::Uninstall(_)
            | Self::Version
            | Self::Internal(_)
            | Self::SimProgram(_) => Scope::Host,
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

// Whether the command line asks for JSON, read before clap parses it; what
// follows `--` belongs to the command a sandbox runs.
pub(crate) fn json_requested(arguments: impl IntoIterator<Item = OsString>) -> bool {
    arguments
        .into_iter()
        .take_while(|argument| argument != "--")
        .any(|argument| argument == "--json")
}

#[cfg(test)]
mod tests;
