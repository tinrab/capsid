use std::{env::consts::ARCH, fs, path::Path};

use capsid_attempt::SupervisorConfig;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, CheckpointId, InstanceId,
    checkpoint::{self, Artifact, Attached, Compatibility, Manifest, PageCache, Programs},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::{
    Purpose, RuntimeConfig,
    firecracker::{PRIVATE_DISK, volume_disk},
};
use capsid_transfer::inspect_artifact;
use serde::{Deserialize, Serialize};

use crate::{
    firecracker,
    layout::{cannot_save, memory_files},
};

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

// Checks that an attempt with `config` can be what the checkpoint `manifest`
// describes, with the files in `directory`. The files are not hashed: each
// piece's seal binds the checkpoint, the file, the piece's place, and the file's
// length, so a damaged file fails as it opens.
pub fn verify_manifest(
    manifest: &Manifest,
    directory: &Path,
    config: &SupervisorConfig,
) -> Result<()> {
    let own = compatibility(&config.runtime)?;
    let strict =
        matches!(&config.runtime, RuntimeConfig::Firecracker(settings) if settings.strict_kernel);
    let compatible = if strict {
        manifest.compatibility == own
    } else {
        // The leader chooses workers with the same kernel for copies.
        manifest.compatibility.outlasts_update_to(&own)
    };
    if manifest.version != versions::CHECKPOINT || !compatible {
        return Err(Error::invalid(
            "checkpoint format, host, or runtime is incompatible",
        ));
    }

    for (file, expected) in files(manifest) {
        if fs::metadata(directory.join(&file))?.len() != expected.size_bytes {
            return Err(Error::corrupt(format!(
                "the checkpoint's {file} file is not the size its manifest records"
            )));
        }
    }

    // What a gVisor sandbox reads of its image comes from the worker's unpacked
    // copy.
    if matches!(manifest.attached, Attached::Firecracker { .. })
        && manifest.attached != firecracker::attached(config)?
    {
        return Err(Error::corrupt(
            "the checkpoint was captured from another disk, kernel, or guest agent",
        ));
    }
    Ok(())
}

// The names of a checkpoint's files: the memory, the state, the private disk,
// then each volume.
pub(crate) fn names(manifest: &Manifest) -> impl Iterator<Item = String> {
    memory_files(&manifest.attached)
        .iter()
        .copied()
        .chain([PRIVATE_DISK])
        .map(str::to_owned)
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
    names(manifest).zip(sealed.files()).collect()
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

    if matches!(&config.runtime, RuntimeConfig::Gvisor(settings) if !settings.saves) {
        return Err(Error::unsupported(
            "this host's gVisor can't save and restore a sandbox; `capsid doctor` says why",
        ));
    }
    Ok(())
}

// What a host has to have in common with this one to restore what `runtime`
// saves here.
pub fn compatibility(runtime: &RuntimeConfig) -> Result<Compatibility> {
    let programs = match runtime {
        RuntimeConfig::Firecracker(settings) => Programs::Firecracker {
            host_kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
                .trim()
                .into(),
            vmm: inspect_artifact(&settings.firecracker)?,
        },
        RuntimeConfig::Gvisor(settings) => settings.programs(),
        RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => return Err(cannot_save()),
    };
    let cpu = fs::read_to_string("/proc/cpuinfo")?;
    let cpu: String = cpu
        .lines()
        .filter(|line| CPU_FIELDS.iter().any(|prefix| line.starts_with(prefix)))
        .collect::<Vec<_>>()
        .join("\n");
    Ok(Compatibility {
        architecture: ARCH.into(),
        cpu_digest: ContentDigest::of(cpu.as_bytes()),
        programs,
    })
}
