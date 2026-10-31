//! Helper process entry points. Roles spawn these with `cell internal NAME`.

use std::{io, process::ExitCode};

use cell::{
    domain::ProcessIdentity, egress, formatter, host, preparation, publication, supervisor,
    volume_jobs,
};

use crate::args::InternalCommands;

pub(super) fn run(command: &InternalCommands) -> io::Result<ExitCode> {
    match command {
        InternalCommands::PrepareImage { state_dir, id } => {
            preparation::run(state_dir, *id).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::PrepareImageWorker {
            state_dir,
            id,
            owner_pid,
            owner_start_ticks,
        } => preparation::run_worker(
            state_dir,
            *id,
            ProcessIdentity {
                pid: *owner_pid,
                start_ticks: *owner_start_ticks,
            },
        )
        .map(|()| ExitCode::SUCCESS),
        InternalCommands::FormatPrivateDisk {
            state_dir,
            instance,
            attempt,
            staging,
            owner_pid,
            owner_start_ticks,
        } => formatter::run(
            state_dir,
            *instance,
            *attempt,
            *staging,
            ProcessIdentity {
                pid: *owner_pid,
                start_ticks: *owner_start_ticks,
            },
        )
        .map(|()| ExitCode::SUCCESS),
        InternalCommands::PrepareVolume { state_dir, id } => {
            volume_jobs::run_worker(state_dir, *id).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::PublishService {
            state_dir,
            workload,
        } => publication::run(state_dir, *workload).map(|()| ExitCode::SUCCESS),
        InternalCommands::Supervise { state_dir, attempt } => {
            supervisor::run(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::NetworkGateway { state_dir, attempt } => {
            egress::run_gateway(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::NetworkProxy { state_dir, attempt } => {
            egress::run_proxy(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::NetworkDns { state_dir, attempt } => {
            egress::run_dns(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
        }
        InternalCommands::KillVmm { state_dir, attempt } => {
            let result = (|| -> io::Result<()> {
                let snapshot: supervisor::Snapshot = host::read_json(
                    &state_dir
                        .join("attempts")
                        .join(attempt.to_string())
                        .join("status.json"),
                )?;
                if snapshot.attempt != *attempt || snapshot.host_boot_id != host::boot_id()? {
                    return Err(io::Error::other(
                        "VMM identity does not belong to this boot attempt",
                    ));
                }
                if let supervisor::ProcessState::Running { process } = snapshot.runtime {
                    host::terminate_process(&process)
                } else {
                    Err(io::Error::other("attempt has no running VMM"))
                }
            })();
            result.map(|()| ExitCode::SUCCESS)
        }
    }
}
