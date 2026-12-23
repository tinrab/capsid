use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_daemon::doctor::{self, CheckStatus, DoctorOptions};
use capsid_error::Result;
use clap::Args;

use crate::output::Output;

#[derive(Args)]
pub(crate) struct DoctorArgs {
    #[arg(
        long,
        default_value = ".",
        help = "The directory a daemon would keep its state in"
    )]
    storage_path: PathBuf,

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
        help = "The guest asset bundle to verify and fingerprint, as the daemon's --guest-assets"
    )]
    guest_assets: Option<PathBuf>,
}

pub(crate) fn run(args: DoctorArgs, output: Output) -> Result<ExitCode> {
    let report = doctor::inspect(&DoctorOptions {
        storage_path: args.storage_path,
        docker_socket: args.docker_socket,
        runsc: args.runsc,
        host_runtime: args.host_runtime,
        edge_shared: args.edge_shared,
        guest_assets: args.guest_assets,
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
