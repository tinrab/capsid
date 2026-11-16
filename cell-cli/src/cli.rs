use std::{ffi::OsString, path::PathBuf};

use cell::{
    domain::RequestId,
    error::{Error, Result},
};
use clap::{Args, Parser, Subcommand};

use crate::{
    checkpoint, cluster, context, daemon, doctor, egress, images, instances, job_group, ledger,
    node, output, peer, pool, private_network, proxy, recovery, registry, secret, service, ssh,
    template, volumes, workload, workspace,
};

const CONCEPTS: &str = "\
Commands are listed by concept:
  Sandboxes            run ps inspect attempts logs exec cp forward start stop cancel rm
                       checkpoint restore
  Jobs and services    deploy workload scale job-group
  Templates            template pool image pull
  Resources            volume network secret egress workspace ledger
  Hosts and clusters   up daemon context ssh node worker proxy cluster peer recovery
                       doctor version";

#[derive(Parser)]
#[command(
    name = "cell",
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

    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    #[command(flatten)]
    Instance(instances::Command),

    #[command(flatten)]
    Checkpoint(checkpoint::Command),

    #[command(flatten)]
    Workload(workload::Command),

    JobGroup {
        #[command(subcommand)]
        command: job_group::Command,
    },

    Template {
        #[command(subcommand)]
        command: template::Command,
    },

    Pool {
        #[command(subcommand)]
        command: pool::Command,
    },

    #[command(flatten)]
    Image(images::Command),

    Volume {
        #[command(subcommand)]
        command: volumes::Command,
    },

    Network {
        #[command(subcommand)]
        command: private_network::Command,
    },

    Ledger {
        #[command(subcommand)]
        command: ledger::Command,
    },

    Secret {
        #[command(subcommand)]
        command: secret::Command,
    },

    Registry {
        #[command(subcommand)]
        command: registry::Command,
    },

    Egress {
        #[command(subcommand)]
        command: egress::Command,
    },

    Workspace {
        #[command(subcommand)]
        command: workspace::Command,
    },

    Up(service::UpArgs),

    Daemon(Box<daemon::DaemonArgs>),

    Context {
        #[command(subcommand)]
        command: context::Command,
    },

    Ssh(ssh::SshArgs),

    Node {
        #[command(subcommand)]
        command: node::Command,
    },

    Worker(Box<daemon::WorkerArgs>),

    Proxy {
        #[command(subcommand)]
        command: proxy::Command,
    },

    Cluster {
        #[command(subcommand)]
        command: cluster::Command,
    },

    Peer {
        #[command(subcommand)]
        command: peer::Command,
    },

    Recovery {
        #[command(subcommand)]
        command: recovery::Command,
    },

    Doctor(doctor::DoctorArgs),

    Version,

    #[command(hide = true)]
    Transport(ssh::TransportArgs),

    #[command(name = cell::host::internal::SUBCOMMAND, hide = true)]
    Internal {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<OsString>,
    },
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
            | Self::JobGroup { .. }
            | Self::Template { .. }
            | Self::Pool { .. }
            | Self::Image(_)
            | Self::Volume { .. }
            | Self::Network { .. }
            | Self::Ledger { .. }
            | Self::Registry { .. }
            | Self::Egress { .. }
            | Self::Workspace { .. }
            | Self::Cluster { .. } => Scope::Daemon,
            Self::Secret { command } => command.scope(),
            Self::Node { command } => command.scope(),
            Self::Up(_) | Self::Daemon(_) | Self::Transport(_) => Scope::LocalSocket,
            Self::Ssh(_) => Scope::Ssh,
            Self::Context { .. }
            | Self::Worker(_)
            | Self::Proxy { .. }
            | Self::Peer { .. }
            | Self::Recovery { .. }
            | Self::Doctor(_)
            | Self::Version
            | Self::Internal { .. } => Scope::Host,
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

#[derive(Args, Clone, Copy)]
pub(crate) struct RequestArgs {
    #[arg(long)]
    request_id: Option<RequestId>,
}

impl RequestArgs {
    // Announce the identity on stderr so an interrupted command can be retried
    // with the same request.
    pub(crate) fn announce(self, what: &str, json: bool) -> RequestId {
        let id = self.request_id.unwrap_or_else(RequestId::new);
        output::announce(what, id, json);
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
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn test_command_tree_is_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn test_host_commands_refuse_a_daemon_selection() -> std::result::Result<(), clap::Error> {
        let cli = Cli::try_parse_from(["cell", "--socket", "/run/api.sock", "version"])?;
        assert!(cli.validate_target().is_err());
        let cli = Cli::try_parse_from(["cell", "--socket", "/run/api.sock", "node", "inspect"])?;
        assert!(cli.validate_target().is_ok());
        let cli = Cli::try_parse_from(["cell", "--context", "remote", "daemon"])?;
        assert!(cli.validate_target().is_err());
        let cli = Cli::try_parse_from(["cell", "ps", "--json"])?;
        assert!(cli.json);
        Ok(())
    }
}
