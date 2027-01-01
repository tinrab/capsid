mod agent;
mod barrier;
mod checks;
mod connections;
mod containers;
mod control;
mod conversion;
mod copy;
mod credentials;
mod crypt;
mod forwarding;
mod guest;
mod guest_api;
mod identity;
mod layer;
mod lifecycle;
mod local_api;
mod namespace;
mod pause;
mod platform;
mod process;
mod renewal;
mod sessions;
mod storage;
mod tree;
mod trust;
mod volumes;
mod wakefulness;
mod workspaces;

use std::{
    process::{Command, ExitCode, id},
    sync::Arc,
    thread,
};

use capsid_core::ErrorReport;
use capsid_guest::{Error, Result, boot, transport::Transport};
use capsid_protocol::boot::{Network, Platform};
use clap::{Parser, Subcommand};
use rustix::{
    fs::sync,
    process::{Pid, Resource, Signal, WaitOptions, getrlimit, kill_process, setrlimit, waitpid},
};

use crate::{
    agent::Agent, control::Control, identity::ApplicationRoot, process::kill_all,
    wakefulness::Wakefulness,
};

const SELF: &str = "/proc/self/exe";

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
    Stopped,

    #[command(hide = true)]
    WorkspaceClient(workspaces::ClientArguments),

    #[command(hide = true)]
    WorkspaceCleanup(workspaces::CleanupArguments),
}

fn run() -> Result<()> {
    if id() != 1 {
        return Err(Error::invalid(
            "capsid-agent must run as PID 1 inside the guest",
        ));
    }

    raise_file_limit()?;
    let boot = platform::boot()?;
    if boot.platform == Platform::Vm {
        namespace::create()?;
    }

    let transport = Transport::for_platform(boot.platform);
    let root = ApplicationRoot::open(platform::application_root())?;
    // Docker provides the resolver configuration, and the host runtime copies
    // the host's.
    if boot.network != Network::Isolated && matches!(boot.platform, Platform::Vm | Platform::Gvisor)
    {
        root.configure_dns()?;
    }

    if boot.platform == Platform::Vm {
        root.ensure_machine_id(boot.attempt)?;
    }

    let wakefulness = Arc::new(Wakefulness::default());
    let storage = guest::start(&transport, &wakefulness)?;

    let mut agent = Agent::create(&boot, root, transport.clone(), storage, wakefulness)?;
    Control::start(&boot, &transport, &mut agent)?.serve()?;
    kill_all();
    sync();
    agent.unmount_volumes()?;
    platform::shutdown()
}

// The process of a container that only holds a network namespace for another;
// Capsid ends it with SIGKILL.
fn hold() -> ! {
    loop {
        thread::park();
    }
}

// Leaves a stopped process behind, as a capture does.
fn stopped() -> Result<()> {
    let child = Command::new(SELF).arg("hold").spawn()?;
    let pid = Pid::from_child(&child);
    kill_process(pid, Signal::STOP)?;
    waitpid(Some(pid), WaitOptions::UNTRACED)?;
    Ok(())
}

// Each stream that the agent carries holds several descriptors, and the kernel
// starts PID 1 with a soft limit too low for the streams it admits.
fn raise_file_limit() -> Result<()> {
    let mut limit = getrlimit(Resource::Nofile);
    limit.current = limit.maximum;
    setrlimit(Resource::Nofile, limit)?;
    Ok(())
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
        None => report("CAPSID_AGENT_FAILED", run()),
        Some(Mode::BootNetwork) => report(
            "boot network failed",
            boot::load().map(|boot| println!("{}", boot.network)),
        ),
        Some(Mode::Hold) => hold(),
        Some(Mode::Stopped) => report("no process was stopped", stopped()),
        Some(Mode::WorkspaceClient(arguments)) => report(
            "workspace client failed",
            workspaces::run_client(&arguments),
        ),
        Some(Mode::WorkspaceCleanup(arguments)) => workspaces::run_cleanup(&arguments),
    }
}
