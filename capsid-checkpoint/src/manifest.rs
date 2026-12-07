use std::{env::consts::ARCH, fs, path::Path};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    AttemptId, CheckpointId, InstanceId,
    checkpoint::{Compatibility, Manifest},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::{
    Purpose,
    firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY},
};
use capsid_transfer::{inspect_artifact, verify_artifact};
use rustix::process::geteuid;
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
    pub version: u32,
    pub checkpoint: CheckpointId,
    pub source_resumed: bool,
    pub error: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CaptureIntent {
    pub version: u32,
    pub id: CheckpointId,
    pub instance: InstanceId,
    pub source_attempt: AttemptId,

    pub in_place: bool,
}

pub fn verify_manifest(manifest: &Manifest, root: &Path, firecracker: &Path) -> Result<()> {
    if manifest.version != versions::STATE_RECORD
        || manifest.compatibility != compatibility(firecracker)?
    {
        return Err(Error::invalid(
            "checkpoint format, host, or VMM is incompatible",
        ));
    }

    let directory = root.checkpoint(manifest.id);
    for (file, expected) in [
        (SNAPSHOT_MEMORY, &manifest.memory),
        (SNAPSHOT_MACHINE, &manifest.machine_state),
        (PRIVATE_DISK, &manifest.private_disk),
    ] {
        verify_artifact(expected, &directory.join(file))?;
    }

    let prepared = PreparedImage::open(root, &manifest.spec.image)?;
    verify_artifact(&manifest.kernel, &prepared.kernel.path)?;
    verify_artifact(&manifest.runtime, &prepared.runtime.path)?;
    verify_artifact(&manifest.application, &prepared.application.path)?;
    Ok(())
}

// Volumes stay with their instance, so only a checkpoint that resumes in
// place may include them.
pub(crate) fn validate(config: &SupervisorConfig, in_place: bool) -> Result<()> {
    if !matches!(config.purpose, Purpose::Application) || config.publisher.is_some() {
        return Err(Error::unsupported(
            "checkpoints require a standalone application instance",
        ));
    }

    if !in_place && !config.spec.mounts.is_empty() {
        return Err(Error::unsupported(
            "checkpoints with named volumes are not supported",
        ));
    }

    if !config.startup_workspaces.is_empty() || !config.spec.workspaces.is_empty() {
        return Err(Error::unsupported(
            "checkpoints with shared workspaces are not supported",
        ));
    }

    if config.private_context.is_some() || config.spec.private_network.is_some() {
        return Err(Error::unsupported(
            "checkpoints with private-network attachments are not supported",
        ));
    }

    if !config.spec.secret_environment.is_empty() {
        return Err(Error::unsupported(
            "checkpoints with managed-secret references are not supported",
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
        uid: geteuid().as_raw(),
        architecture: ARCH.into(),
        kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
            .trim()
            .into(),
        cpu_digest: ContentDigest::of(cpu.as_bytes()),
        firecracker: inspect_artifact(firecracker)?,
    })
}
