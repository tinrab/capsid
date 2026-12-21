use std::{
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::MetadataExt,
    path::Path,
    process::{self, Stdio},
    thread::Builder,
    time::Duration,
};

use capsid_core::{IgnoreNotFound, thread::JoinExt as _, units::mib};
use capsid_disk::{self as disk, Disk, DiskClaims, Ext4};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, VolumeDir};
use capsid_model::{
    AttemptId, ProcessIdentity, Runtime, RuntimeMode, Validate, VolumeId,
    time::BootId,
    volume::{Filesystem, PROVISIONER_MEMORY_MIB, Spec, Volume},
};
use capsid_protocol::{reason, volume::Format};
use capsid_transfer::{modified, set_modified};
use rustix::{
    fs::{FallocateFlags, fallocate},
    process::Resource,
};
use serde::{Deserialize, Serialize};

use crate::check_backend;

// A provisioning worker and its formatter can coexist. Bound both processes
// and reserve their combined address-space budget alongside applications.
const MAX_OPEN_FILES: u64 = 128;

const FORMAT_TIMEOUT: Duration = Duration::from_secs(180);

const MAX_DIAGNOSTIC_BYTES: usize = 4096;

const DIAGNOSTIC_STACK_BYTES: usize = 256 * 1024;

#[derive(Serialize, Deserialize)]
pub(crate) struct Config {
    pub(crate) id: VolumeId,
    pub(crate) attempt: AttemptId,
    pub(crate) spec: Spec,
    pub(crate) mode: RuntimeMode,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WorkerStatus {
    pub(crate) id: VolumeId,
    pub(crate) attempt: AttemptId,
    pub(crate) host_boot_id: BootId,
    pub(crate) process: ProcessIdentity,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Publication {
    pub(crate) id: VolumeId,
    pub(crate) attempt: AttemptId,
    pub(crate) device: u64,
    pub(crate) inode: u64,
    pub(crate) bytes: u64,
}

pub(crate) fn dead(root: &StateRoot, volume: &Volume) -> Result<bool> {
    let Some(status): Option<WorkerStatus> =
        capsid_host::read_json_optional(&root.volume(volume.id).worker())?
    else {
        return Ok(true);
    };
    if status.id != volume.id || status.attempt != volume.attempt {
        return Err(Error::corrupt("volume worker status names another volume"));
    }
    Ok(status.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::process_is_live(&status.process)?)
}

pub(crate) fn verify_publication(
    root: &StateRoot,
    id: VolumeId,
    attempt: AttemptId,
    size_mib: u64,
    publication: &Publication,
) -> Result<()> {
    let metadata = fs::symlink_metadata(root.volume(id).data())?;
    if publication.id != id
        || publication.attempt != attempt
        || !metadata.is_file()
        || metadata.len() != mib(size_mib)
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
pub(crate) fn publish_import(root: &StateRoot, volume: &Volume) -> Result<()> {
    let path = root.volume(volume.id);
    let Some(config): Option<Config> = capsid_host::read_json_optional(&path.config())? else {
        return Err(Error::busy("the imported volume has no configuration yet"));
    };
    let mode = config.mode;
    let data = path.data();
    let file = fs::OpenOptions::new().write(true).open(&data)?;
    // Allocating blocks counts as a write.
    let written = modified(&data)?;
    fallocate(&file, FallocateFlags::empty(), 0, mib(volume.spec.size_mib))?;
    set_modified(&file, written)?;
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
    capsid_host::atomic_json(&path.ready(), &publication)?;
    Ok(())
}

pub fn run_provisioner(root: &StateRoot, id: VolumeId) -> Result<()> {
    capsid_host::limit_resources(&[
        (Resource::As, mib(PROVISIONER_MEMORY_MIB)),
        (Resource::Nofile, MAX_OPEN_FILES),
    ])?;
    let path = root.volume(id);
    check_backend(&path)?;
    let config: Config = capsid_host::read_json(&path.config())?;
    if config.id != id {
        return Err(Error::corrupt("volume configuration names another volume"));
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
        &path.worker(),
        &WorkerStatus {
            id,
            attempt: config.attempt,
            host_boot_id: capsid_host::boot_id()?,
            process: capsid_host::process_identity(process::id())?,
        },
    )?;
    let result = prepare(root, &config, &mut claims);
    if let Err(error) = &result {
        capsid_host::atomic_json(&path.failed(), &reason::of(&error))?;
    }
    result
}

// The filesystem of the volume `id`, which the agent formats on its drive
// for the supervisor that reads it here.
pub fn filesystem(root: &StateRoot, id: VolumeId) -> Result<Format> {
    let config: Config = capsid_host::read_json(&root.volume(id).config())?;
    Ok(format_of(id, &config.spec))
}

fn format_of(id: VolumeId, spec: &Spec) -> Format {
    Format {
        uid: spec.uid,
        gid: spec.gid,
        uuid: Some(id.as_uuid()),
        quota: spec.filesystem == Filesystem::Ext4Quota,
        bytes_per_inode: None,
    }
}

fn finished(path: &VolumeDir) -> Result<bool> {
    Ok(path.ready().try_exists()? || path.failed().try_exists()?)
}

fn prepare(root: &StateRoot, config: &Config, claims: &mut DiskClaims) -> Result<()> {
    let path = root.volume(config.id);
    let stage = path.staging();
    let data = path.data();
    let proof = path.prepared();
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
    capsid_host::atomic_json(&path.ready(), &publication)?;
    fault::point(root, "volume_published", config.attempt)?;
    Ok(())
}

fn format(
    root: &StateRoot,
    config: &Config,
    claims: &mut DiskClaims,
    stage: &Path,
) -> Result<Publication> {
    fs::remove_file(stage).ignore_not_found()?;

    let capacity = mib(config.spec.size_mib);
    let file = disk::allocate(stage, capacity)?;
    fault::point(root, "volume_allocated", config.attempt)?;
    // A VM's agent formats its volume inside the encryption, the first time
    // it finds the drive blank.
    if config.spec.runtime != Runtime::Firecracker {
        run_formatter(config, claims, stage)?;
        disk::reserve(&file, capacity, "volume backing")?;
    }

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
    let mut command = Ext4 {
        format: format_of(config.id, &config.spec),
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
        .stack_size(DIAGNOSTIC_STACK_BYTES)
        .spawn(move || read_tail(&mut stderr))?;
    let Some(status) = capsid_host::wait_bounded(&mut formatter, FORMAT_TIMEOUT)? else {
        return Err(capsid_host::timed_out("volume formatting").into());
    };
    let diagnostic = reader.join_named("formatter diagnostic worker")??;
    if !status.success() {
        return Err(Error::internal(format!(
            "volume formatting failed: {}",
            String::from_utf8_lossy(&diagnostic).escape_debug()
        )));
    }
    Ok(())
}

fn read_tail(reader: &mut impl Read) -> io::Result<Vec<u8>> {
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
