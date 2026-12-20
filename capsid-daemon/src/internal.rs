use std::{ffi::OsString, os::unix::process::CommandExt, process::Command};

use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::ProcessIdentity;
use capsid_preparation as preparation;
use capsid_proxy::ingress::Remotes;
use capsid_publication as publication;
use capsid_runtime::firecracker;
use capsid_supervisor::{gvisor, host};
use capsid_task::{Invocation, Task};
use capsid_volume as volume;
use tokio::signal::unix::{SignalKind, signal};

use crate::{helper_process, runtime};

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
        Task::NetworkUplink { attempt } => match capsid_network::run_uplink(state, attempt)? {},
        Task::HostUnpack { attempt } => host::run_unpack(state, attempt),
        Task::HostLaunch { attempt } => host::run_launch(state, attempt),
        Task::HostInit { attempt } => host::run_init(state, attempt),
        Task::GvisorUnpack { attempt } => gvisor::run_unpack(state, attempt),
        Task::GvisorLaunch { attempt } => gvisor::run_launch(state, attempt),
        Task::GvisorInit { attempt } => gvisor::run_init(state, attempt),
        Task::GvisorSave { attempt } => gvisor::run_save(state, attempt),
        Task::Confine {
            root,
            devices,
            program,
        } => match firecracker::confine(&root, &devices, &program)? {},
        Task::Join { owner, program } => join(&owner, &program),
        Task::EdgeAddress => edge_address(state),
    }
}

fn join(owner: &ProcessIdentity, program: &[OsString]) -> Result<()> {
    let (executable, arguments) = program
        .split_first()
        .ok_or_else(|| Error::invalid("internal join names no program"))?;
    capsid_host::join_namespaces(owner)?;
    Err(Command::new(executable).args(arguments).exec().into())
}

fn edge_address(state: &StateRoot) -> Result<()> {
    // A service manager stops every process of the daemon at once, and the
    // helper still has to clean up then. Its children would inherit signals
    // that it blocks or ignores, but not those that it catches.
    runtime::block_on(async {
        for kind in [
            SignalKind::terminate(),
            SignalKind::interrupt(),
            SignalKind::hangup(),
        ] {
            drop(signal(kind)?);
        }
        Ok(())
    })?;
    capsid_announce::run(state)
}
