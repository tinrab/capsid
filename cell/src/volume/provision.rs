use std::{
    fs::{self, File, OpenOptions},
    io::Read,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::Path,
    process::{Command, Stdio},
    thread::Builder,
    time::Duration,
};

use serde::{Deserialize, Serialize};

use super::{Filesystem, Volume, VolumeSpec, check_backend, directory};
use crate::{
    disk::{Disk, DiskClaims},
    domain::{AttemptId, ProcessIdentity, VolumeId},
    error::{Error, Result},
    fault, host, reason,
    supervisor::RuntimeMode,
};

// A provisioning worker and its formatter can coexist. Bound both processes
// and reserve their combined address-space budget alongside applications.
pub(crate) const PROCESS_MEMORY_MIB: u64 = 256;
const MAX_OPEN_FILES: u64 = 128;
const FORMAT_TIMEOUT: Duration = Duration::from_secs(180);
const FORMAT_POLL_INTERVAL: Duration = Duration::from_millis(20);
const MAX_DIAGNOSTIC_BYTES: usize = 4096;
const NOBODY: u32 = 65534;

#[derive(Serialize, Deserialize)]
pub(crate) struct Config {
    pub id: VolumeId,
    pub attempt: AttemptId,
    pub spec: VolumeSpec,
    pub mode: RuntimeMode,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WorkerStatus {
    pub id: VolumeId,
    pub attempt: AttemptId,
    pub boot: String,
    pub process: ProcessIdentity,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Publication {
    id: VolumeId,
    attempt: AttemptId,
    device: u64,
    inode: u64,
    bytes: u64,
}

pub(crate) fn dead(root: &Path, volume: &Volume) -> Result<bool> {
    let path = directory(root, volume.id).join("worker.json");
    let Some(status): Option<WorkerStatus> = host::read_json_optional(&path)? else {
        return Ok(true);
    };
    if status.id != volume.id || status.attempt != volume.attempt {
        return Err(Error::internal("volume worker identity mismatch"));
    }
    Ok(status.boot != host::boot_id()? || !host::process_is_live(&status.process)?)
}

pub(crate) fn verify_publication(
    root: &Path,
    id: VolumeId,
    attempt: AttemptId,
    size_mib: u64,
    publication: &Publication,
) -> Result<()> {
    let metadata = fs::symlink_metadata(directory(root, id).join("data.ext4"))?;
    if publication.id != id
        || publication.attempt != attempt
        || !metadata.is_file()
        || metadata.len() != size_mib * 1024 * 1024
        || publication.bytes != metadata.len()
        || metadata.blocks().saturating_mul(512) < metadata.len()
        || publication.device != metadata.dev()
        || publication.inode != metadata.ino()
    {
        return Err(Error::conflict(
            "published volume identity or backing file changed",
        ));
    }
    Ok(())
}

pub fn provision(root: &Path, id: VolumeId) -> Result<()> {
    limit_resources()?;
    let path = directory(root, id);
    check_backend(&path)?;
    let config: Config = host::read_json(&path.join("config.json"))?;
    if config.id != id {
        return Err(Error::internal("volume configuration identity mismatch"));
    }

    config.spec.validate()?;
    if finished(&path)? {
        return Ok(());
    }

    let mut claims = DiskClaims::acquire(root, vec![Disk::Volume(id)], config.attempt)?;
    if finished(&path)? {
        claims.release()?;
        return Ok(());
    }

    host::detach_supervisor_session()?;
    host::atomic_json(
        &path.join("worker.json"),
        &WorkerStatus {
            id,
            attempt: config.attempt,
            boot: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
        },
    )?;
    let result = prepare(root, &config, &mut claims);
    if let Err(error) = &result {
        host::atomic_json(&path.join("failed.json"), &reason::of(&error))?;
    }
    result
}

fn limit_resources() -> Result<()> {
    for (resource, value) in [
        (
            rustix::process::Resource::As,
            PROCESS_MEMORY_MIB * 1024 * 1024,
        ),
        (rustix::process::Resource::Nofile, MAX_OPEN_FILES),
    ] {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
            resource,
            rustix::process::Rlimit {
                current: Some(inherited.current.map_or(value, |limit| limit.min(value))),
                maximum: Some(inherited.maximum.map_or(value, |limit| limit.min(value))),
            },
        )?;
    }
    Ok(())
}

fn finished(path: &Path) -> Result<bool> {
    Ok(path.join("ready.json").try_exists()? || path.join("failed.json").try_exists()?)
}

fn prepare(root: &Path, config: &Config, claims: &mut DiskClaims) -> Result<()> {
    let path = directory(root, config.id);
    let stage = path.join("staging.ext4");
    let data = path.join("data.ext4");
    let proof = path.join("prepared.json");
    if !proof.try_exists()? {
        if data.try_exists()? {
            return Err(Error::conflict(
                "unpublished volume has no formatting proof; replacement refused",
            ));
        }

        let publication = format(root, config, claims, &stage)?;
        host::atomic_json(&proof, &publication)?;
        fault::point(root, "volume_prepared", config.attempt)?;
    }

    let publication: Publication = host::read_json(&proof)?;
    if !data.try_exists()? {
        host::rename_durable(&stage, &data)?;
    }

    verify_publication(
        root,
        config.id,
        config.attempt,
        config.spec.size_mib,
        &publication,
    )?;
    if config.mode == RuntimeMode::Jailed {
        rustix::fs::chown(
            &data,
            Some(rustix::process::Uid::from_raw(NOBODY)),
            Some(rustix::process::Gid::from_raw(NOBODY)),
        )?;
    }

    File::open(&data)?.sync_all()?;
    claims.release()?;
    host::atomic_json(&path.join("ready.json"), &publication)?;
    fault::point(root, "volume_published", config.attempt)?;
    Ok(())
}

fn format(
    root: &Path,
    config: &Config,
    claims: &mut DiskClaims,
    stage: &Path,
) -> Result<Publication> {
    if stage.try_exists()? {
        fs::remove_file(stage)?;
    }

    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(stage)?;
    fs::set_permissions(stage, fs::Permissions::from_mode(0o600))?;
    let capacity = config.spec.size_mib * 1024 * 1024;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, capacity)?;
    file.sync_all()?;
    fault::point(root, "volume_allocated", config.attempt)?;
    run_formatter(config, claims, stage)?;

    // Some formatter implementations can discard or sparsify the
    // fresh file. Reassert its physical reservation before publication.
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, capacity)?;
    file.sync_all()?;
    let metadata = file.metadata()?;
    if metadata.blocks().saturating_mul(512) < capacity {
        return Err(Error::internal(
            "volume backing did not retain its full physical allocation",
        ));
    }

    Ok(Publication {
        id: config.id,
        attempt: config.attempt,
        device: metadata.dev(),
        inode: metadata.ino(),
        bytes: capacity,
    })
}

fn run_formatter(config: &Config, claims: &mut DiskClaims, stage: &Path) -> Result<()> {
    let spec = &config.spec;
    let quota = match spec.filesystem {
        Filesystem::Ext4 => "",
        Filesystem::Ext4Quota => ",quotatype=usrquota",
    };
    let mut command = Command::new("mkfs.ext4");
    command
        .args(["-q", "-F", "-U"])
        .arg(config.id.to_string())
        .arg("-E")
        .arg(format!(
            "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0,nodiscard{quota}",
            spec.uid, spec.gid
        ))
        .args(spec.filesystem.mkfs_options())
        .arg(stage)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut formatter = claims.spawn(&mut command)?;
    let mut stderr = formatter
        .stderr
        .take()
        .ok_or_else(|| Error::internal("formatter diagnostic pipe missing"))?;
    let reader = Builder::new()
        .name("volume-diagnostic".into())
        .stack_size(256 * 1024)
        .spawn(move || read_tail(&mut stderr))?;
    let Some(status) = host::poll_until(FORMAT_TIMEOUT, FORMAT_POLL_INTERVAL, || {
        formatter.try_wait()
    })?
    else {
        formatter.kill()?;
        formatter.wait()?;
        return Err(host::timed_out("volume formatting").into());
    };
    let diagnostic = reader
        .join()
        .map_err(|_| Error::internal("formatter diagnostic worker failed"))??;
    if !status.success() {
        return Err(Error::internal(format!(
            "volume formatting failed: {}",
            String::from_utf8_lossy(&diagnostic).escape_debug()
        )));
    }
    Ok(())
}

fn read_tail(reader: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut tail = Vec::new();
    let mut buffer = [0; 1024];
    loop {
        let count = reader.read(&mut buffer)?;
        if count == 0 {
            return Ok(tail);
        }

        tail.extend_from_slice(&buffer[..count]);
        if tail.len() > MAX_DIAGNOSTIC_BYTES {
            tail.drain(..tail.len() - MAX_DIAGNOSTIC_BYTES);
        }
    }
}
