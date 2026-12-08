use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_daemon::doctor::{self, CheckStatus, DoctorOptions};
use capsid_error::Result;
use clap::Args;

use crate::output;

const MINIMUM_FREE_BYTES: u64 = 3 * 1024 * 1024 * 1024;

#[derive(Args)]
pub(crate) struct DoctorArgs {
    #[arg(long, default_value = ".")]
    storage_path: PathBuf,

    #[arg(long)]
    docker_socket: Option<PathBuf>,

    #[arg(long, requires = "docker_socket")]
    gvisor_runtime: Option<String>,

    #[arg(long, requires = "docker_socket")]
    gvisor_gpu_runtime: Option<String>,

    // Checks what the host runtime needs, as `daemon --allow-host-runtime`.
    #[arg(long)]
    host_runtime: bool,
}

pub(crate) fn run(args: DoctorArgs, json: bool) -> Result<ExitCode> {
    let report = doctor::inspect(&DoctorOptions {
        storage_path: args.storage_path,
        minimum_free_bytes: MINIMUM_FREE_BYTES,
        docker_socket: args.docker_socket,
        gvisor_runtime: args.gvisor_runtime,
        gvisor_gpu_runtime: args.gvisor_gpu_runtime,
        host_runtime: args.host_runtime,
    });
    output::show(json, &report, |out| {
        for check in &report.checks {
            let label = match check.status {
                CheckStatus::Passed => "PASS",
                CheckStatus::Failed => "FAIL",
            };
            writeln!(out, "{label} {}: {}", check.name, check.detail)?;
            if let Some(remedy) = check.remedy {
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
