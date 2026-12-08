mod agent;
mod barrier;
mod checks;
mod control;
mod copy;
mod credentials;
mod forwarding;
mod guest;
mod identity;
mod layer;
mod platform;
mod probe;
mod process;
mod pause;
mod sessions;
mod volumes;
mod workspaces;

use std::{fs, process::ExitCode};

use capsid_guest::{Error, Result, files::IgnoreNotFound, transport::Transport};
use capsid_protocol::boot::{Network, Platform};
use clap::{Parser, Subcommand};
use nix::{
    sys::signal::{Signal, kill},
    unistd::{Pid, sync},
};

use crate::{agent::Agent, control::Control, identity::ApplicationRoot};

const CLONE_STATE: [&str; 2] = [platform::COPY_STATE, platform::IDENTITY_STATE];

#[derive(Parser)]
#[command(name = "capsid-agent", about = "Guest init and application supervisor")]
struct Arguments {
    #[command(subcommand)]
    mode: Option<Mode>,
}

#[derive(Subcommand)]
enum Mode {
    #[command(hide = true)]
    BootNetwork,

    #[command(hide = true)]
    Hold,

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
        return Err(Error::Invalid(
            "capsid-agent must run as PID 1 inside the guest",
        ));
    }

    let boot = platform::boot()?;
    let transport = Transport::for_platform(boot.platform);
    let root = ApplicationRoot::open(platform::application_root())?;
    if boot.fresh_template {
        for name in CLONE_STATE {
            fs::remove_dir_all(platform::data_root().join(name)).ignore_not_found()?;
        }

        root.initialize_clone(boot.attempt)?;
    }

    // A container runtime provides the resolver configuration.
    if boot.network != Network::Isolated && boot.platform == Platform::Vm {
        root.configure_dns()?;
    }

    guest::start(&transport)?;

    let mut agent = Agent::create(&boot, root, transport.clone())?;
    Control::start(&boot, &transport, &mut agent)?.serve()?;
    let _ = kill(Pid::from_raw(-1), Signal::SIGKILL);
    sync();
    agent.unmount_volumes()?;
    platform::shutdown()
}

// The process of a container that only holds a network namespace for another;
// Capsid ends it with SIGKILL.
fn hold() -> ! {
    loop {
        std::thread::park();
    }
}

fn report(context: &str, result: Result<()>) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{context}: {}", capsid_guest::diagnostic(&error));
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    match Arguments::parse().mode {
        // A failed PID-1 init must fail the boot rather than claim readiness.
        None => report("CAPSID_AGENT_FAILED", run()),
        Some(Mode::BootNetwork) => report(
            "boot network failed",
            capsid_guest::boot::load().map(|boot| println!("{}", boot.network)),
        ),
        Some(Mode::Hold) => hold(),
        Some(Mode::ContainerProbe { gpu }) => report("container probe failed", probe::run(gpu)),
        Some(Mode::WorkspaceClient(arguments)) => report(
            "workspace client failed",
            workspaces::run_client(&arguments),
        ),
        Some(Mode::WorkspaceCleanup(arguments)) => workspaces::run_cleanup(&arguments),
    }
}
