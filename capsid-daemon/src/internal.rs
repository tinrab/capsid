use std::{ffi::OsString, os::unix::process::CommandExt, process::Command};

use capsid_disk as disk;
use capsid_error::{Error, Result};
use capsid_host::{Namespace, StateRoot};
use capsid_model::{AttemptId, ProcessIdentity};
use capsid_preparation as preparation;
use capsid_proxy::ingress::Remotes;
use capsid_publication as publication;
use capsid_runtime::firecracker;
use capsid_supervisor::{gvisor, host};
use capsid_task::{AttemptTask, Invocation, Task};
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
        Task::Attempt { kind, attempt } => run_attempt(state, kind, attempt),
        Task::Confine {
            root,
            devices,
            program,
        } => match firecracker::confine(&root, &devices, &program)? {},
        Task::Join { owner, program } => join(&owner, &program),
        Task::LendMemory { owner, bytes } => Ok(firecracker::lend_memory(&owner, bytes)?),
        Task::EdgeAddress => edge_address(state),
    }
}

fn run_attempt(state: &StateRoot, kind: AttemptTask, attempt: AttemptId) -> Result<()> {
    match kind {
        AttemptTask::Supervise => capsid_supervisor::run(state, attempt),
        AttemptTask::NetworkGateway => helper_process::run_gateway(state, attempt),
        AttemptTask::NetworkProxy => helper_process::run_proxy(state, attempt),
        AttemptTask::NetworkDns => helper_process::run_dns(state, attempt),
        AttemptTask::NetworkUplink => match capsid_network::run_uplink(state, attempt)? {},
        AttemptTask::HostUnpack => host::run_unpack(state, attempt),
        AttemptTask::HostLaunch => host::run_launch(state, attempt),
        AttemptTask::HostInit => host::run_init(state, attempt),
        AttemptTask::GvisorUnpack => gvisor::run_unpack(state, attempt),
        AttemptTask::GvisorLaunch => gvisor::run_launch(state, attempt),
        AttemptTask::GvisorInit => gvisor::run_init(state, attempt),
        AttemptTask::GvisorSave => gvisor::run_save(state, attempt),
    }
}

fn join(owner: &ProcessIdentity, program: &[OsString]) -> Result<()> {
    let (executable, arguments) = program
        .split_first()
        .ok_or_else(|| Error::invalid("internal join names no program"))?;
    capsid_host::join_namespaces(owner, &[Namespace::User, Namespace::Network])?;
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
