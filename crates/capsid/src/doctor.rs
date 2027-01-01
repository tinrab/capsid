use std::{
    env,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_daemon::doctor::{self, CheckStatus, DoctorOptions};
use capsid_error::Result;
use clap::Args;
use rustix::process::geteuid;

use crate::{
    install::{
        layout::{CONTROLLER_STATE, CURRENT_BIN, CURRENT_GUEST_ASSETS, WORKER_STATE},
        record::HostRecord,
    },
    output::Output,
};

#[derive(Args)]
pub(crate) struct DoctorArgs {
    #[arg(
        long,
        help = "The directory a daemon would keep its state in; as root the installed daemon's by default, and otherwise the current one"
    )]
    storage_path: Option<PathBuf>,

    #[arg(
        long,
        help = "Check only what a controller needs that runs no instances, as `daemon --no-worker`; the default where one is installed"
    )]
    no_worker: bool,

    #[arg(long, help = "The Docker socket to check")]
    docker_socket: Option<PathBuf>,

    #[arg(
        long,
        value_name = "PATH",
        help = "The gVisor `runsc` to check; found on PATH by default"
    )]
    runsc: Option<PathBuf>,

    #[arg(
        long,
        help = "Check what the host runtime needs, as `daemon --allow-host-runtime`"
    )]
    host_runtime: bool,

    #[arg(
        long,
        help = "Check what addresses shared between edges need, as `daemon --edge-shared`"
    )]
    edge_shared: bool,

    #[arg(
        long,
        env = "CAPSID_GUEST_ASSETS",
        help = "The guest asset bundle to verify and fingerprint, as the daemon's --guest-assets; the installed release's by default"
    )]
    guest_assets: Option<PathBuf>,
}

// The state directory of the daemon that `capsid install` set up, which only
// root may use.
fn installed_state() -> Result<Option<PathBuf>> {
    if !geteuid().is_root() {
        return Ok(None);
    }

    for state in [CONTROLLER_STATE, WORKER_STATE] {
        if Path::new(state).try_exists()? {
            return Ok(Some(state.into()));
        }
    }
    Ok(None)
}

// Whether the daemon that `capsid install` set up runs instances, which only
// root may ask; another host is checked for both.
fn installed_worker() -> Result<bool> {
    if !geteuid().is_root() {
        return Ok(true);
    }

    let installed = HostRecord::load()?;
    Ok(installed.is_none_or(|record| record.setup.worker))
}

fn installed_guest_assets() -> Result<Option<PathBuf>> {
    let assets = Path::new(CURRENT_GUEST_ASSETS);
    Ok(assets.try_exists()?.then(|| assets.to_owned()))
}

pub(crate) fn run(args: DoctorArgs, output: Output) -> Result<ExitCode> {
    let storage_path = match args.storage_path {
        Some(path) => path,
        None => installed_state()?.unwrap_or_else(|| ".".into()),
    };
    let guest_assets = match args.guest_assets {
        Some(assets) => Some(assets),
        None => installed_guest_assets()?,
    };
    let worker = !args.no_worker && installed_worker()?;
    let own = env::current_exe()?;
    let release_directories = own
        .parent()
        .into_iter()
        .chain([Path::new(CURRENT_BIN)])
        .map(Path::to_owned)
        .collect();
    let report = doctor::inspect(&DoctorOptions {
        worker,
        release_directories,
        storage_path,
        docker_socket: args.docker_socket,
        runsc: args.runsc,
        host_runtime: args.host_runtime,
        edge_shared: args.edge_shared,
        guest_assets,
    });
    output.show(&report, |out| {
        for check in &report.checks {
            let label = match check.status {
                CheckStatus::Passed => "PASS",
                CheckStatus::Failed => "FAIL",
            };
            writeln!(out, "{label} {}: {}", check.name, check.detail)?;
            if let Some(remedy) = &check.remedy {
                writeln!(out, "  {remedy}")?;
            }
        }

        writeln!(
            out,
            "Checks apply to this process. Full host qualification also requires the jailed boot test."
        )
    })?;
    Ok(if report.passed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
