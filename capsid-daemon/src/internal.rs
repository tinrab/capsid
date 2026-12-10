use std::ffi::OsString;

use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_preparation as preparation;
use capsid_proxy::ingress::Remotes;
use capsid_publication as publication;
use capsid_supervisor::{gvisor, host};
use capsid_task::{Invocation, Task};
use capsid_volume as volume;

use crate::helper_process;

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let Invocation { state_dir, task } = Invocation::parse(args)
        .map_err(|error| Error::invalid("invalid internal task").with_source(error))?;
    let state = &state_dir;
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
            capsid_host::raise_descriptor_limit()?;
            publication::serve_publisher(state, workload, &Remotes)
        }
        Task::Supervise { attempt } => capsid_supervisor::run(state, attempt),
        Task::NetworkGateway { attempt } => helper_process::run_gateway(state, attempt),
        Task::NetworkProxy { attempt } => helper_process::run_proxy(state, attempt),
        Task::NetworkDns { attempt } => helper_process::run_dns(state, attempt),
        Task::HostUnpack { attempt } => host::run_unpack(state, attempt),
        Task::HostLaunch { attempt } => host::run_launch(state, attempt),
        Task::HostInit { attempt } => host::run_init(state, attempt),
        Task::GvisorUnpack { attempt } => gvisor::run_unpack(state, attempt),
        Task::GvisorLaunch { attempt } => gvisor::run_launch(state, attempt),
        Task::GvisorInit { attempt } => gvisor::run_init(state, attempt),
        Task::GvisorSave { attempt } => gvisor::run_save(state, attempt),
    }
}
