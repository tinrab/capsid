use std::{
    fs, io,
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Command, Stdio},
    time::Duration,
};

use capsid_artifact::image;
use capsid_attempt::SupervisorConfig;
use capsid_core::{ErrorReport, diagnostic, files, poll_until, units::mib};
use capsid_dataset as dataset;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_image::Owners;
use capsid_model::{AttemptId, RuntimeMode};
use capsid_network::NetworkLease;
use capsid_runtime::{
    DiskSource, LaunchSpec, Launcher, RuntimeConfig,
    gvisor::{self, Gvisor, Sandbox, Writable},
    host,
};
use capsid_task::{AttemptTask, Invocation};

use crate::{outputs, unpacking::unpack_image};

const NAMESPACE_TIMEOUT: Duration = Duration::from_secs(10);

const NAMESPACE_POLL_INTERVAL: Duration = Duration::from_millis(5);

// Makes sure the worker has the image unpacked and the attempt its files. The
// supervisor formats a private disk itself.
pub(crate) fn prepare(
    state: &StateRoot,
    config: &SupervisorConfig,
    launch: &LaunchSpec<'_>,
) -> Result<()> {
    ensure_image(state, config)?;
    if let Writable::Directory(directory) = Writable::of(state, config.instance, config.mode)
        && !directory.try_exists()?
    {
        if config.require_existing_disk || launch.disk != DiskSource::Empty {
            return Err(Error::not_found(
                "retained instance files are missing; refusing to create an empty replacement",
            ));
        }

        files::private_directory(&state.instance(config.instance))?;
        files::private_directory(&directory)?;
    }

    Ok(gvisor::prepare(state, launch, settings(config)?)?)
}

// Every instance of an image on this worker shares one unpacked copy. The
// first one unpacks it while the others wait for the lock.
fn ensure_image(state: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    files::private_directory(&state.gvisor_images())?;
    let root = gvisor::image_root(state, &config.spec.image);
    let _lock = capsid_host::lock_file(&gvisor::image_lock(state, &config.spec.image))?;
    if root.try_exists()? {
        return Ok(());
    }

    unpack_image(
        state,
        AttemptTask::GvisorUnpack,
        config.attempt,
        &gvisor::image_staging(state, &config.spec.image),
        &root,
    )
}

pub(crate) fn command(state: &StateRoot, attempt: AttemptId) -> Command {
    let mut command = Invocation::of_attempt(state, AttemptTask::GvisorLaunch, attempt).reexec();
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

// Connects the launcher's network, if the attempt has one, and lets it start
// the sandbox.
pub(crate) fn start(
    mut launcher: Launcher,
    launch: &LaunchSpec<'_>,
    network: Option<&mut NetworkLease>,
) -> Result<Launcher> {
    if let Some(network) = network {
        let own = namespace(Path::new("/proc/thread-self/ns/net"))?;
        let theirs = format!("/proc/{}/ns/net", launcher.id());
        poll_until(NAMESPACE_TIMEOUT, NAMESPACE_POLL_INTERVAL, || {
            if launcher.exited()? {
                return Err(Error::internal(
                    "the gvisor launcher ended before its sandbox started",
                ));
            }
            Ok((namespace(Path::new(&theirs))? != own).then_some(()))
        })?
        .ok_or_else(|| Error::timed_out("the gvisor launcher made no network namespace"))?;
        network.attach_container(launcher.id(), launch.network)?;
    }

    launcher.start()?;
    Ok(launcher)
}

fn namespace(path: &Path) -> io::Result<u64> {
    Ok(fs::metadata(path)?.ino())
}

pub fn run_unpack(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = SupervisorConfig::load(state, attempt)?;
    let image = image::container_image(state, &config.spec.image)?;
    let owners = match config.mode {
        RuntimeMode::Jailed => Owners::Kept,
        RuntimeMode::Confined => Owners::Dropped,
    };
    Ok(host::unpack(
        &image.archive,
        &image.manifest,
        &gvisor::image_staging(state, &config.spec.image),
        owners,
    )?)
}

pub fn run_launch(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = SupervisorConfig::load(state, attempt)?;
    let sandbox = Sandbox::of(state, &config.launch(), settings(&config)?);
    let init = Invocation::of_attempt(state, AttemptTask::GvisorInit, attempt).reexec();
    let saver = || Invocation::of_attempt(state, AttemptTask::GvisorSave, attempt).reexec();
    let status = gvisor::launch(&sandbox, init, saver, io::stdin(), || {
        keep_datasets(state, &config, &sandbox);
    })?;
    if !status.success() {
        return Err(Error::internal(format!(
            "the gvisor sandbox ended: {status}"
        )));
    }
    Ok(())
}

// Keeps the new versions of datasets that the sandbox wrote. The worker
// publishes them if the application ended well. What cannot be kept is only
// reported: the application has ended and its result stands.
fn keep_datasets(state: &StateRoot, config: &SupervisorConfig, sandbox: &Sandbox) {
    for (index, mount) in config.spec.datasets.iter().enumerate() {
        let Some(writer) = outputs::writer(config, mount) else {
            continue;
        };
        if let Err(error) = dataset::collect(
            state,
            &sandbox.written_dataset(index),
            &writer,
            mib(u64::from(config.spec.resources.writable_mib)),
        ) {
            diagnostic::error!(
                "the new version of dataset {} was not kept: {}",
                mount.dataset,
                error.report()
            );
        }
    }
}

pub fn run_init(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = SupervisorConfig::load(state, attempt)?;
    match gvisor::init(&Sandbox::of(state, &config.launch(), settings(&config)?))? {}
}

pub fn run_save(state: &StateRoot, attempt: AttemptId) -> Result<()> {
    let config = SupervisorConfig::load(state, attempt)?;
    match gvisor::save(&Sandbox::of(state, &config.launch(), settings(&config)?))? {}
}

pub(crate) fn settings(config: &SupervisorConfig) -> Result<&Gvisor> {
    match &config.runtime {
        RuntimeConfig::Gvisor(gvisor) => Ok(gvisor),
        RuntimeConfig::Firecracker(_) | RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => Err(
            Error::internal("the attempt does not run in the gvisor runtime"),
        ),
    }
}
