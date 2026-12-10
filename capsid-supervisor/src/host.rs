use std::{
    fs,
    process::{Command, Stdio},
};

use capsid_artifact::image;
use capsid_attempt::SupervisorConfig;
use capsid_core::files;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::Owners;
use capsid_model::AttemptId;
use capsid_runtime::{
    DiskSource, Host, LaunchSpec, RuntimeConfig,
    host::{self, Sandbox},
};
use capsid_task::{Invocation, Task};

// Makes sure the instance has its root, unpacking the image the first time.
// The unpacking runs as a task of its own, inside a user namespace.
pub(crate) fn prepare(
    state: &StateRoot,
    config: &SupervisorConfig,
    launch: &LaunchSpec<'_>,
) -> Result<()> {
    let directory = state.instance(config.instance);
    let root = directory.host_root();
    if !root.try_exists()? {
        if config.require_existing_disk || launch.disk != DiskSource::Empty {
            return Err(Error::not_found(
                "retained instance root is missing; refusing to create an empty replacement",
            ));
        }

        files::private_directory(&directory)?;
        let staging = directory.host_root_staging();
        host::remove_root(&staging)?;
        files::private_directory(&staging)?;
        let output = Invocation::new(
            state,
            Task::HostUnpack {
                attempt: config.attempt,
            },
        )
        .reexec()
        .stdin(Stdio::null())
        .output()?;
        if !output.status.success() {
            host::remove_root(&staging)?;
            return Err(Error::invalid(format!(
                "unpacking the image for the host runtime failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }

        fs::rename(host::unpacked(&staging), &root)?;
        host::remove_root(&staging)?;
    }

    Ok(host::prepare(state, launch)?)
}

// The process that creates the attempt's namespaces; its first process is
// the guest agent.
pub(crate) fn command(state: &StateRoot, attempt: AttemptId) -> Command {
    let mut command = Invocation::new(state, Task::HostLaunch { attempt }).reexec();
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

pub fn run_unpack(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = read_config(state, attempt)?;
    let image = image::container_image(state, &config.spec.image)?;
    let staging = state.instance(config.instance).host_root_staging();
    Ok(host::unpack(
        &image.archive,
        &image.manifest,
        &staging,
        Owners::Dropped,
    )?)
}

pub fn run_launch(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let mut init = Invocation::new(state, Task::HostInit { attempt }).reexec();
    init.stdin(Stdio::null());
    let status = host::launch(init)?;
    if !status.success() {
        return Err(Error::internal(format!(
            "the host runtime's first process ended: {status}"
        )));
    }
    Ok(())
}

pub fn run_init(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = read_config(state, attempt)?;
    let sandbox = Sandbox::of(
        state,
        config.instance,
        config.spec.name.as_str(),
        settings(&config)?,
    );
    match host::init(&sandbox)? {}
}

pub(crate) fn read_config(state: &StateRoot, attempt: AttemptId) -> Result<SupervisorConfig> {
    let config: SupervisorConfig = capsid_host::read_json(&state.attempt(attempt).supervisor())?;
    if config.attempt != attempt {
        return Err(Error::internal(
            "supervisor config has the wrong attempt identity",
        ));
    }
    Ok(config)
}

fn settings(config: &SupervisorConfig) -> Result<&Host> {
    match &config.runtime {
        RuntimeConfig::Host(host) => Ok(host),
        RuntimeConfig::Firecracker(_) | RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) => Err(
            Error::internal("the attempt does not run in the host runtime"),
        ),
    }
}
