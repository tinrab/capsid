use std::{ffi::OsString, process::ExitCode};

use cell::{
    disk,
    error::{Error, Result},
    helper_process,
    host::internal::{Invocation, Task},
    preparation, publication, supervisor, volume,
};

pub(crate) fn run(args: &[OsString]) -> Result<ExitCode> {
    let Invocation { state_dir, task } = Invocation::parse(args.iter().cloned())
        .map_err(|error| Error::invalid("invalid internal task").with_source(error))?;
    let state_dir = state_dir.as_path();
    match task {
        Task::PrepareImage { id } => preparation::supervise(state_dir, id)?,
        Task::PrepareImageWorker { id, owner } => preparation::prepare(state_dir, id, owner)?,
        Task::FormatPrivateDisk {
            instance,
            attempt,
            staging,
            owner,
        } => disk::run_formatter(state_dir, instance, attempt, staging, owner)?,
        Task::PrepareVolume { id } => volume::provision(state_dir, id)?,
        Task::PublishService { workload } => publication::serve_publisher(state_dir, workload)?,
        Task::Supervise { attempt } => supervisor::supervise_attempt(state_dir, attempt)?,
        Task::NetworkGateway { attempt } => helper_process::run_gateway(state_dir, attempt)?,
        Task::NetworkProxy { attempt } => helper_process::run_proxy(state_dir, attempt)?,
        Task::NetworkDns { attempt } => helper_process::run_dns(state_dir, attempt)?,
    }
    Ok(ExitCode::SUCCESS)
}
