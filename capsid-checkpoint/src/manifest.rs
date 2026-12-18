use std::{env::consts::ARCH, fs, os::unix::fs::MetadataExt as _, path::Path};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, outer_uid};
use capsid_model::{
    AttemptId, CheckpointId, InstanceId,
    checkpoint::{Artifact, Compatibility, Manifest, Modified},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::{
    Purpose,
    firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY, volume_disk},
};
use capsid_transfer::inspect_artifact;
use serde::{Deserialize, Serialize};

// The lines of /proc/cpuinfo that decide whether a snapshot runs on a host.
const CPU_FIELDS: [&str; 10] = [
    "vendor_id",
    "cpu family",
    "model\t",
    "model name",
    "stepping",
    "flags",
    "Features",
    "CPU implementer",
    "CPU architecture",
    "CPU part",
];

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureFailure {
    pub schema_version: u32,
    pub checkpoint: CheckpointId,
    pub source_resumed: bool,
    pub error: String,

    // The guest was busy again, so an idle capture didn't start.
    pub busy: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureIntent {
    pub schema_version: u32,
    pub id: CheckpointId,
    pub instance: InstanceId,
    pub source_attempt: AttemptId,

    pub in_place: bool,

    pub keep_running: bool,

    // Only if the guest is still idle.
    pub idle: bool,
}

// A capture that left its sandbox running, which the worker can't tell from
// the VMM's exit.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureDone {
    pub schema_version: u32,
    pub checkpoint: CheckpointId,
}

// Checks that this host can restore the checkpoint `manifest` describes from
// the files in `directory`. They are not hashed: each piece's seal binds the
// checkpoint, the file, the piece's place, and the file's length, so a
// damaged file fails as it opens.
pub fn verify_manifest(
    manifest: &Manifest,
    directory: &Path,
    root: &StateRoot,
    firecracker: &Path,
) -> Result<()> {
    if manifest.version != versions::CHECKPOINT
        || manifest.compatibility != compatibility(firecracker)?
    {
        return Err(Error::invalid(
            "checkpoint format, host, or VMM is incompatible",
        ));
    }

    for (file, expected) in files(manifest) {
        if fs::metadata(directory.join(&file))?.len() != expected.size_bytes {
            return Err(Error::invalid(format!(
                "the checkpoint's {file} file is not the size its manifest records"
            )));
        }
    }

    // Opening the prepared image verifies its files.
    let prepared = PreparedImage::open(root, &manifest.spec.image)?;
    for (prepared, captured) in [
        (&prepared.kernel, &manifest.kernel),
        (&prepared.runtime, &manifest.runtime),
        (&prepared.application, &manifest.application),
    ] {
        if prepared.digest != captured.digest || prepared.size_bytes != captured.size_bytes {
            return Err(Error::invalid(
                "the checkpoint was captured from another prepared image",
            ));
        }
    }
    Ok(())
}

pub(crate) fn modified(disk: &Path) -> Result<Modified> {
    let metadata = fs::metadata(disk)?;
    Ok(Modified {
        seconds: metadata.mtime(),
        nanoseconds: metadata.mtime_nsec(),
    })
}

// The files of a checkpoint with what its manifest records of each: the
// memory, the machine state, the private disk, then each volume.
pub fn files(manifest: &Manifest) -> Vec<(String, &Artifact)> {
    let mut files = vec![
        (SNAPSHOT_MEMORY.to_owned(), &manifest.memory),
        (SNAPSHOT_MACHINE.to_owned(), &manifest.machine_state),
        (PRIVATE_DISK.to_owned(), &manifest.private_disk),
    ];
    files.extend(
        manifest
            .volumes
            .iter()
            .enumerate()
            .map(|(index, artifact)| (volume_disk(index), artifact)),
    );
    files
}

pub(crate) fn validate(config: &SupervisorConfig) -> Result<()> {
    // A workload's replica, which publishes its ports, is captured only while it
    // keeps running and never restored into; the controller holds that rule.
    if !matches!(config.purpose, Purpose::Application) {
        return Err(Error::unsupported(
            "checkpoints require an application instance",
        ));
    }

    if !config.startup_workspaces.is_empty() || !config.spec.workspaces.is_empty() {
        return Err(Error::unsupported(
            "checkpoints with shared workspaces are not supported",
        ));
    }

    Ok(())
}

pub fn compatibility(firecracker: &Path) -> Result<Compatibility> {
    let cpu = fs::read_to_string("/proc/cpuinfo")?;
    let cpu: String = cpu
        .lines()
        .filter(|line| CPU_FIELDS.iter().any(|prefix| line.starts_with(prefix)))
        .collect::<Vec<_>>()
        .join("\n");
    Ok(Compatibility {
        uid: outer_uid()?,
        architecture: ARCH.into(),
        kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
            .trim()
            .into(),
        cpu_digest: ContentDigest::of(cpu.as_bytes()),
        firecracker: inspect_artifact(firecracker)?,
    })
}
