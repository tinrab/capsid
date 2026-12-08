use std::ffi::OsString;

use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_preparation as preparation;
use capsid_proxy::ingress::Remotes;
use capsid_publication as publication;
use capsid_task::{Invocation, Task};
use capsid_volume as volume;

use crate::helper_process;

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
        Task::PublishService { workload } => {
            publication::serve_publisher(state, workload, &Remotes)
        }
        Task::Supervise { attempt } => capsid_supervisor::run(state, attempt),
        Task::NetworkGateway { attempt } => helper_process::run_gateway(state, attempt),
        Task::NetworkProxy { attempt } => helper_process::run_proxy(state, attempt),
        Task::NetworkDns { attempt } => helper_process::run_dns(state, attempt),
        Task::UnpackHostRoot { attempt } => capsid_supervisor::run_host_unpack(state, attempt),
        Task::LaunchHost { attempt } => capsid_supervisor::run_host_launch(state, attempt),
        Task::InitHost { attempt } => capsid_supervisor::run_host_init(state, attempt),
    }
}
