mod agent;
mod checkpoint;
mod control;
mod copy;
mod forwarding;
mod guest;
mod identity;
mod platform;
mod probe;
mod process;
mod readiness;
mod sessions;
mod volumes;
mod workspaces;

use std::{fs, io, process::ExitCode};

use agent::Agent;
use cell_guest::{Error, Result, transport::Transport};
use cell_protocol::{
    ErrorReport,
    boot::{Network, Platform},
};
use clap::{Parser, Subcommand};
use control::Control;
use identity::ApplicationRoot;
use nix::{
    sys::signal::{Signal, kill},
    unistd::{Pid, sync},
};

const CLONE_STATE: [&str; 2] = [".cell-copy", ".cell-identity"];

#[derive(Parser)]
#[command(name = "cell-agent", about = "Guest init and application supervisor")]
struct Arguments {
    #[command(subcommand)]
    mode: Option<Mode>,
}

#[derive(Subcommand)]
enum Mode {
    #[command(hide = true)]
    BootNetwork,

    #[command(hide = true)]
    ContainerProbe {
        #[arg(long)]
        gpu: bool,
    },

    #[command(hide = true)]
    WorkspaceClient(workspaces::ClientArguments),

    #[command(hide = true)]
    WorkspaceCleanup(workspaces::CleanupArguments),
}

fn run() -> Result<()> {
    if std::process::id() != 1 {
        return Err(Error::Rejected(
            "cell-agent must run as PID 1 inside the guest",
        ));
    }

    let boot = platform::boot()?;
    let transport = Transport::for_platform(boot.platform);
    let root = ApplicationRoot::open(platform::application_root())?;
    if boot.fresh_template {
        for name in CLONE_STATE {
            match fs::remove_dir_all(platform::data_root().join(name)) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }

        root.initialize_clone(&boot.attempt)?;
    }

    // A container runtime provides the resolver configuration.
    if boot.network != Network::Isolated && boot.platform == Platform::Vm {
        root.configure_dns()?;
    }

    guest::start(&transport)?;
    if boot.platform == Platform::Container && boot.network == Network::Egress {
        guest::start_proxy(&transport)?;
    }

    let mut agent = Agent::create(&boot, root)?;
    Control::start(&boot, &transport, &mut agent)?.serve()?;
    let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
    sync();
    if let Some(volumes) = &mut agent.volumes {
        volumes.unmount()?;
    }
    platform::shutdown()
}

fn report(context: &str, result: Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{context}: {}", error.report());
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    match Arguments::parse().mode {
        // A failed PID-1 init must fail the boot rather than claim readiness.
        None => report("CELL_AGENT_FAILED", run()),
        Some(Mode::BootNetwork) => report(
            "boot network failed",
            cell_guest::boot::load().map(|boot| println!("{}", boot.network.name())),
        ),
        Some(Mode::ContainerProbe { gpu }) => report("container probe failed", probe::run(gpu)),
        Some(Mode::WorkspaceClient(arguments)) => report(
            "workspace client failed",
            workspaces::run_client(&arguments),
        ),
        Some(Mode::WorkspaceCleanup(arguments)) => workspaces::run_cleanup(&arguments),
    }
}
