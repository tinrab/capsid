use std::{
    fs,
    os::unix::{
        fs::{FileTypeExt as _, MetadataExt as _, symlink},
        net::UnixListener,
    },
    path::Path,
    time::Duration,
};

use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::{self as checkpoint, Gate, opened};
use capsid_core::{IgnoreNotFound as _, files, poll_until};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{RuntimeMode, versions};
use capsid_protocol::{
    CheckpointId, ContentDigest,
    boot::{RELISTEN_FILE, guest_socket},
    checkpoint::{Action, Notice, Phase},
    ports,
};
use capsid_runtime::{
    Channel, Process,
    firecracker::PRIVATE_DISK,
    gvisor::{Gvisor, Sandbox, Saved},
    host::remove_root,
};
use rustix::fs::sync;

use crate::snapshot::{Failure, Manifest, Plan};

const RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

const SAVE_TIMEOUT: Duration = Duration::from_mins(2);

const MAX_SOCKETS: usize = 64;

const POLL_INTERVAL: Duration = Duration::from_millis(10);

// What `runsc` and the launcher wrote. The guest chose the modes of the files in it,
// so only the directory itself is moved.
const SAVED: &str = "saved";

// The programs that a state was saved with, which can't restore that of others.
pub(crate) fn programs(settings: &Gvisor) -> Result<ContentDigest> {
    let mut found = Vec::new();
    for program in [&settings.runsc, &settings.agent] {
        let metadata = fs::metadata(program)?;
        found.push((
            program,
            metadata.size(),
            metadata.ino(),
            metadata.mtime(),
            metadata.mtime_nsec(),
        ));
    }
    Ok(ContentDigest::of(&serde_json::to_vec(&found)?))
}

// Links a saved state to where the launcher restores it from. The launcher copies
// the files of a sandbox that has no disk of its own.
pub(crate) fn claim(
    state: &StateRoot,
    config: &SupervisorConfig,
    source: &Path,
    manifest: &Manifest,
    disk: &Path,
) -> Result<()> {
    let sandbox = Sandbox::of(state, &config.launch(), config.runtime.gvisor()?);
    files::private_directory(&sandbox.directory)?;
    if config.mode == RuntimeMode::Jailed {
        opened::clone_disk(
            &source.join(PRIVATE_DISK),
            disk,
            Some(manifest.disk_bytes),
            false,
        )?;
    }
    Ok(symlink(source.join(SAVED), sandbox.restored())?)
}

pub(crate) fn unclaim(state: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    let sandbox = Sandbox::of(state, &config.launch(), config.runtime.gvisor()?);
    fs::remove_file(sandbox.restored()).ignore_not_found()?;
    Ok(())
}

// Puts sockets into the channel directory where the saved sandbox had some:
// gVisor looks for every file that it knew of. Whoever listens there replaces
// them.
pub(crate) fn stand_in(
    state: &StateRoot,
    config: &SupervisorConfig,
    sockets: &[String],
) -> Result<()> {
    let channel = state.instance(config.instance).channel();
    for name in sockets {
        let path = channel.join(name);
        if !path.try_exists()? {
            UnixListener::bind(&path)?;
            if config.mode == RuntimeMode::Jailed {
                capsid_host::chown_nobody(&path)?;
            }
        }
    }
    relisten(state, config)
}

fn sockets(channel: &Path) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(channel)? {
        let entry = entry?;
        if entry.file_type()?.is_socket() {
            names.extend(entry.file_name().into_string().ok());
        }
    }

    // `check_channel` allows no more than a few, but a guest is quick.
    if names.len() > MAX_SOCKETS {
        return Err(Error::invalid("the sandbox has too many sockets"));
    }
    Ok(names)
}

// Lets an agent listen again that waits since it was saved.
fn relisten(state: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    let channel = state.instance(config.instance).channel();
    capsid_host::create_private(&channel.join(RELISTEN_FILE))?;
    Ok(())
}

// Saves the sandbox into `staging` and lets it go on.
pub(crate) fn freeze(
    state: &StateRoot,
    config: &SupervisorConfig,
    plan: &Plan,
    process: &mut Process,
    disk: &Path,
    staging: &Path,
    gate: &Gate,
) -> Result<Manifest, Failure> {
    let sandbox = Sandbox::of(
        state,
        &config.launch(),
        config.runtime.gvisor().map_err(Error::from)?,
    );
    let channel = Channel::of(state, &config.launch());
    let checkpoint = CheckpointId::new();
    fs::remove_file(sandbox.channel.join(RELISTEN_FILE)).ignore_not_found()?;
    fs::remove_file(sandbox.save_result()).ignore_not_found()?;
    let mut prepared = false;
    let saved = (|| {
        let prepare = Action::Prepare {
            checkpoint,
            notice: Some(Notice::Plain),
            flush: false,
            drop_cache: false,
        };
        let status = checkpoint::guest(config, &channel, prepare, gate)?;
        prepared = true;
        checkpoint::confirm_quiesced(config, &status, checkpoint)?;
        let memory_bytes = save(config, process, &sandbox, disk, staging)?;
        Ok(Manifest {
            schema_version: versions::STATE_RECORD,
            key: plan.key.clone(),
            checkpoint,
            source_attempt: config.attempt,
            after_setup: plan.after_setup,
            host_boot_id: capsid_host::boot_id()?,
            compatibility: None,
            sockets: sockets(&sandbox.channel)?,
            host_key: None,
            memory_bytes,
            machine_bytes: 0,
            disk_bytes: match config.mode {
                RuntimeMode::Jailed => fs::metadata(staging.join(PRIVATE_DISK))?.len(),
                RuntimeMode::Confined => 0,
            },
        })
    })();
    let released = relisten(state, config).and_then(|()| {
        let cancel = Action::Cancel {
            checkpoint,
            captured: false,
        };
        checkpoint::await_guest(
            RELEASE_TIMEOUT,
            POLL_INTERVAL,
            || checkpoint::guest(config, &channel, cancel.clone(), gate),
            |status| status.phase == Phase::Running,
            Error::timed_out("the sandbox did not go on after it was saved"),
        )
    });
    match released {
        Err(error) if prepared => Err(Failure::Fatal(error)),
        _ => saved.map_err(|error| {
            // The attempt's directory is later removed without care for modes.
            let _ = remove_root(&sandbox.saved());
            Failure::Skipped(error)
        }),
    }
}

fn save(
    config: &SupervisorConfig,
    process: &mut Process,
    sandbox: &Sandbox,
    disk: &Path,
    staging: &Path,
) -> Result<u64> {
    let socket = guest_socket(&sandbox.channel, ports::GUEST);
    poll_until(RELEASE_TIMEOUT, POLL_INTERVAL, || {
        Ok::<_, Error>((!socket.try_exists()?).then_some(()))
    })?
    .ok_or_else(|| Error::timed_out("the agent kept its socket"))?;

    process.save()?;
    let saved: Saved = poll_until(SAVE_TIMEOUT, POLL_INTERVAL, || {
        if process.try_wait()?.is_some() {
            return Err(Error::internal("the sandbox ended while it was saved"));
        }
        Ok(capsid_host::read_json_optional(&sandbox.save_result())?)
    })?
    .ok_or_else(|| Error::timed_out("saving the sandbox took too long"))?;
    if let Some(error) = saved.error {
        return Err(Error::internal(error));
    }

    fs::rename(sandbox.saved(), staging.join(SAVED))?;
    if config.mode == RuntimeMode::Jailed {
        // What the sandbox wrote has to be in the file that is copied.
        sync();
        capsid_host::clone_private(disk, &staging.join(PRIVATE_DISK), None)?;
    }
    Ok(saved.bytes)
}
