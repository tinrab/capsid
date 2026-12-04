use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
    process::Stdio,
    thread::Builder,
    time::Duration,
};

use capsid_model::{
    AttemptId, ProcessIdentity, RuntimeMode, Validate, VolumeId,
    time::BootId,
    volume::{Spec, Volume},
};
use capsid_protocol::reason;
use serde::{Deserialize, Serialize};

use super::{check_backend, directory};
use capsid_disk::{self as disk, Disk, DiskClaims, Ext4};
use capsid_fault as fault;
use capsid_error::{Error, Result};

// A provisioning worker and its formatter can coexist. Bound both processes
// and reserve their combined address-space budget alongside applications.
const MAX_OPEN_FILES: u64 = 128;
const FORMAT_TIMEOUT: Duration = Duration::from_secs(180);
const FORMAT_POLL_INTERVAL: Duration = Duration::from_millis(20);
const MAX_DIAGNOSTIC_BYTES: usize = 4096;

#[derive(Serialize, Deserialize)]
pub(crate) struct Config {
    pub id: VolumeId,
    pub attempt: AttemptId,
    pub spec: Spec,
    pub mode: RuntimeMode,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WorkerStatus {
    pub id: VolumeId,
    pub attempt: AttemptId,
    pub boot: BootId,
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
    let Some(status): Option<WorkerStatus> = capsid_host::read_json_optional(&path)? else {
        return Ok(true);
    };
    if status.id != volume.id || status.attempt != volume.attempt {
        return Err(Error::internal("volume worker identity mismatch"));
    }
    Ok(status.boot != capsid_host::boot_id()? || !capsid_host::process_is_live(&status.process)?)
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

// Publishes a volume whose data.ext4 a worker imported from another worker.
// The import may be sparse; the publication requires every block allocated.
pub(crate) fn publish_import(root: &Path, volume: &Volume) -> Result<()> {
    let path = directory(root, volume.id);
    let Some(config): Option<Config> = capsid_host::read_json_optional(&path.join("config.json"))?
    else {
        return Err(Error::busy("the imported volume has no configuration yet"));
    };
    let mode = config.mode;
    let data = path.join("data.ext4");
    let file = fs::OpenOptions::new().write(true).open(&data)?;
    let bytes = volume.spec.size_mib * 1024 * 1024;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, bytes)?;
    file.sync_all()?;
    if mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&data)?;
    }

    let metadata = file.metadata()?;
    let publication = Publication {
        id: volume.id,
        attempt: volume.attempt,
        device: metadata.dev(),
        inode: metadata.ino(),
        bytes: metadata.len(),
    };
    verify_publication(
        root,
        volume.id,
        volume.attempt,
        volume.spec.size_mib,
        &publication,
    )?;
    capsid_host::atomic_json(&path.join("ready.json"), &publication)?;
    Ok(())
}

pub(crate) fn run(root: &Path, id: VolumeId) -> Result<()> {
    limit_resources()?;
    let path = directory(root, id);
    check_backend(&path)?;
    let config: Config = capsid_host::read_json(&path.join("config.json"))?;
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

    capsid_host::detach_supervisor_session()?;
    capsid_host::atomic_json(
        &path.join("worker.json"),
        &WorkerStatus {
            id,
            attempt: config.attempt,
            boot: capsid_host::boot_id()?,
            process: capsid_host::process_identity(std::process::id())?,
        },
    )?;
    let result = prepare(root, &config, &mut claims);
    if let Err(error) = &result {
        capsid_host::atomic_json(&path.join("failed.json"), &reason::of(&error))?;
    }
    result
}

fn limit_resources() -> Result<()> {
    for (resource, value) in [
        (
            rustix::process::Resource::As,
            capsid_model::volume::PROVISIONER_MEMORY_MIB * 1024 * 1024,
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
        capsid_host::atomic_json(&proof, &publication)?;
        fault::point(root, "volume_prepared", config.attempt)?;
    }

    let publication: Publication = capsid_host::read_json(&proof)?;
    if !data.try_exists()? {
        capsid_host::rename_durable(&stage, &data)?;
    }

    verify_publication(
        root,
        config.id,
        config.attempt,
        config.spec.size_mib,
        &publication,
    )?;
    if config.mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&data)?;
    }

    File::open(&data)?.sync_all()?;
    claims.release()?;
    capsid_host::atomic_json(&path.join("ready.json"), &publication)?;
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

    let capacity = disk::mib(config.spec.size_mib);
    let file = disk::allocate(stage, capacity)?;
    fault::point(root, "volume_allocated", config.attempt)?;
    run_formatter(config, claims, stage)?;
    disk::reserve(&file, capacity, "volume backing")?;
    let metadata = file.metadata()?;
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
    let mut command = Ext4 {
        filesystem: spec.filesystem,
        uid: spec.uid,
        gid: spec.gid,
        uuid: Some(config.id.to_string()),
        source: None,
    }
    .mkfs(stage);
    command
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
    let Some(status) = capsid_host::poll_until(FORMAT_TIMEOUT, FORMAT_POLL_INTERVAL, || {
        formatter.try_wait()
    })?
    else {
        formatter.kill()?;
        formatter.wait()?;
        return Err(capsid_host::timed_out("volume formatting").into());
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
