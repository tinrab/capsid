use std::ffi::OsString;

use capsid_error::{Error, Result};
use capsid_task::{Invocation, Task};

use capsid_disk as disk;
use crate::helper_process;
use capsid_preparation as preparation;
use capsid_volume as volume;

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let Invocation { state_dir, task } = Invocation::parse(args)
        .map_err(|error| Error::invalid("invalid internal task").with_source(error))?;
    let state = state_dir.as_path();
    match task {
        Task::PrepareImage { id } => preparation::run_guard(state, id),
        Task::PrepareImageWorker { id, owner } => preparation::run_executor(state, id, owner),
        Task::FormatPrivateDisk {
            instance,
            attempt,
            staging,
            owner,
        } => disk::run_formatter(state, instance, attempt, staging, owner),
        Task::PrepareVolume { id } => volume::run_provisioner(state, id),
        Task::PublishService { workload } => helper_process::run_publisher(state, workload),
        Task::Supervise { attempt } => capsid_supervisor::run(state, attempt),
        Task::NetworkGateway { attempt } => helper_process::run_gateway(state, attempt),
        Task::NetworkProxy { attempt } => helper_process::run_proxy(state, attempt),
        Task::NetworkDns { attempt } => helper_process::run_dns(state, attempt),
    }
}

