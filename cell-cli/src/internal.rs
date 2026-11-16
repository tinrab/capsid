use std::{ffi::OsString, io, path::Path, process::ExitCode};

use cell::{
    domain::AttemptId,
    formatter,
    host::{
        self, StateLayout,
        internal::{Invocation, Task},
    },
    netns, preparation, publication, supervisor, volume_jobs,
};

pub(crate) fn run(args: &[OsString]) -> io::Result<ExitCode> {
    let Invocation { state_dir, task } =
        Invocation::parse(args.iter().cloned()).map_err(io::Error::other)?;
    let state_dir = state_dir.as_path();
    match task {
        Task::PrepareImage { id } => preparation::run(state_dir, id),
        Task::PrepareImageWorker { id, owner } => preparation::run_worker(state_dir, id, owner),
        Task::FormatPrivateDisk {
            instance,
            attempt,
            staging,
            owner,
        } => Ok(formatter::run(
            state_dir, instance, attempt, staging, owner,
        )?),
        Task::PrepareVolume { id } => volume_jobs::run_worker(state_dir, id),
        Task::PublishService { workload } => Ok(publication::run(state_dir, workload)?),
        Task::Supervise { attempt } => Ok(supervisor::run(state_dir, attempt)?),
        Task::NetworkGateway { attempt } => Ok(netns::run_gateway(state_dir, attempt)?),
        Task::NetworkProxy { attempt } => Ok(netns::run_proxy(state_dir, attempt)?),
        Task::NetworkDns { attempt } => Ok(netns::run_dns(state_dir, attempt)?),
        Task::KillVmm { attempt } => kill_vmm(state_dir, attempt),
    }
    .map(|()| ExitCode::SUCCESS)
}

fn kill_vmm(state_dir: &Path, attempt: AttemptId) -> io::Result<()> {
    let snapshot: supervisor::Snapshot = host::read_json(&state_dir.attempt(attempt).status())?;
    if snapshot.attempt != attempt || snapshot.host_boot_id != host::boot_id()? {
        return Err(io::Error::other(
            "VMM identity does not belong to this boot attempt",
        ));
    }
    if let supervisor::ProcessState::Running { process } = snapshot.runtime {
        host::terminate_process(&process)
    } else {
        Err(io::Error::other("attempt has no running VMM"))
    }
}
