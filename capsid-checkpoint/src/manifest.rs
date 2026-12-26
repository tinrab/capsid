use std::{env::consts::ARCH, fs, path::Path};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, CheckpointId, InstanceId,
    checkpoint::{self, Artifact, Compatibility, Manifest, PageCache},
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

    pub purpose: checkpoint::Purpose,

    pub keep_running: bool,

    // In place of the sandbox's own setting.
    pub page_cache: Option<PageCache>,
}

// A capture that left its sandbox running, which the worker can't tell from
// the VMM's exit.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureDone {
    pub schema_version: u32,

    pub checkpoint: CheckpointId,
}

capsid_host::versioned!(
    CaptureFailure => versions::STATE_RECORD,
    CaptureIntent => versions::STATE_RECORD,
    CaptureDone => versions::STATE_RECORD,
);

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
            return Err(Error::corrupt(format!(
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
            return Err(Error::corrupt(
                "the checkpoint was captured from another prepared image",
            ));
        }
    }
    Ok(())
}

// The names of a checkpoint's files: the memory, the machine state, the private
// disk, then each volume.
pub(crate) fn names(manifest: &Manifest) -> impl Iterator<Item = String> {
    [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE, PRIVATE_DISK]
        .map(str::to_owned)
        .into_iter()
        .chain((0..volume_count(manifest)).map(volume_disk))
}

// How many volumes the checkpoint holds: one for each mount, or none if it left
// them where they are.
pub(crate) fn volume_count(manifest: &Manifest) -> usize {
    if manifest.left_volumes.is_empty() {
        manifest.spec.mounts.len()
    } else {
        0
    }
}

// The sealed files of a checkpoint, with what its manifest records of each.
pub fn files(manifest: &Manifest) -> Vec<(String, &Artifact)> {
    let Some(sealed) = &manifest.sealed else {
        return Vec::new();
    };
    names(manifest)
        .zip(
            [&sealed.memory, &sealed.machine_state, &sealed.private_disk]
                .into_iter()
                .chain(&sealed.volumes),
        )
        .collect()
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
        architecture: ARCH.into(),
        kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
            .trim()
            .into(),
        cpu_digest: ContentDigest::of(cpu.as_bytes()),
        firecracker: inspect_artifact(firecracker)?,
    })
}
