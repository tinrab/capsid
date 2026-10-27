//! Full-session checkpoints bound to one standalone instance and source host.
//!
//! Checkpoint files contain private application state. Creation is owned by the
//! source supervisor; restore must allocate a fresh attempt before rebinding it.

use crate::{
    domain::{AttemptId, InstanceId, InstanceSpec},
    supervisor::SupervisorConfig,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Path, PathBuf},
    time::Duration,
};
use uuid::Uuid;

mod capture;
pub(crate) mod firecracker;
pub(crate) mod quota;
pub(crate) mod restore;
pub(crate) mod runtime;
pub(crate) use capture::cancel_capture;
pub(crate) use capture::capture;

/// Durable checkpoint manifest version, independent of supervisor observations.
pub const VERSION: u32 = 1;
/// Aggregate logical checkpoint storage budget, including temporary disk copies.
pub const STORAGE_BUDGET: u64 = 4 * 1024 * 1024 * 1024;
/// Free disk capacity that checkpoint operations must leave available.
pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(120);

/// A bounded, hashed checkpoint file with a fixed role and no caller-selected path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    /// File size before publication, including sparse holes.
    pub size_bytes: u64,
    /// SHA-256 digest over every logical byte.
    pub sha256: String,
}
impl Artifact {
    pub(crate) fn inspect(path: &Path) -> io::Result<Self> {
        Self::inspect_file(open_file(path)?)
    }
    fn inspect_file(mut file: File) -> io::Result<Self> {
        let size_bytes = file.metadata()?.len();
        let mut digest = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        let mut read = 0;
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            read += count as u64;
            if read > size_bytes {
                return Err(invalid("checkpoint file grew during verification"));
            }
            digest.update(&buffer[..count]);
        }
        if read != size_bytes {
            return Err(invalid("checkpoint file changed during verification"));
        }
        Ok(Self {
            size_bytes,
            sha256: format!("{:x}", digest.finalize()),
        })
    }
    pub(crate) fn verify(&self, path: &Path) -> io::Result<()> {
        let file = open_file(path)?;
        if file.metadata()?.len() != self.size_bytes || self.sha256.len() != 64 {
            return Err(invalid("checkpoint file digest or size does not match"));
        }
        let actual = Self::inspect_file(file)?;
        if actual.size_bytes != self.size_bytes || actual.sha256 != self.sha256 {
            return Err(invalid("checkpoint file digest or size does not match"));
        }
        Ok(())
    }
}

/// Host-selected identity and configuration for one supervised capture.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureIntent {
    pub version: u32,
    pub id: Uuid,
    pub instance: InstanceId,
    pub source_attempt: AttemptId,
}

/// Compatibility checks use identities, not an assumption that snapshot load can succeed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Compatibility {
    /// Effective host owner allowed to read and restore private state.
    pub uid: u32,
    /// Stable source machine identity.
    pub machine: String,
    /// Source architecture.
    pub architecture: String,
    /// Host kernel release.
    pub kernel: String,
    /// Digest of CPU identity and capability flags.
    pub cpu_sha256: String,
    /// Exact VMM executable digest.
    pub firecracker: Artifact,
}

/// Immutable files and metadata from one consistent full snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Containment mode whose device paths the saved machine uses.
    pub mode: crate::supervisor::RuntimeMode,
    /// Durable format version.
    pub version: u32,
    /// Stable checkpoint identity.
    pub id: Uuid,
    /// Original instance, preserved by restore.
    pub instance: InstanceId,
    /// Attempt captured by this checkpoint.
    pub source_attempt: AttemptId,
    /// Frozen configuration, including the image identity and declared ports.
    pub spec: InstanceSpec,
    /// Source host and VMM compatibility information.
    pub compatibility: Compatibility,
    /// Guest memory backing file, immutable for the life of each restored VMM.
    pub memory: Artifact,
    /// Firecracker machine and device state.
    pub machine_state: Artifact,
    /// Private writable disk captured while the VMM is paused.
    pub private_disk: Artifact,
    /// Immutable kernel required by the instance.
    pub kernel: Artifact,
    /// Immutable guest runtime required by the instance.
    pub runtime: Artifact,
    /// Immutable application image required by the instance.
    pub application: Artifact,
}

impl Manifest {
    /// Check the manifest, host identity, and complete checkpoint contents before restore.
    pub fn verify(&self, root: &Path, firecracker: &Path) -> io::Result<()> {
        if self.version != VERSION || self.compatibility != compatibility(firecracker)? {
            return Err(invalid("checkpoint format, host, or VMM is incompatible"));
        }
        let directory = directory(root, self.id);
        for (file, expected) in [
            ("memory", &self.memory),
            ("machine", &self.machine_state),
            ("private.ext4", &self.private_disk),
        ] {
            expected.verify(&directory.join(file))?;
        }
        let image = root.join("images").join(&self.spec.image);
        let prepared = crate::image::PreparedImage::load(&image.join("prepared.json"))
            .map_err(io::Error::other)?;
        self.kernel.verify(prepared.kernel.path())?;
        self.runtime.verify(prepared.runtime.path())?;
        self.application.verify(prepared.application.path())?;
        Ok(())
    }
    /// Total logical bytes kept by this checkpoint, excluding shared immutable image assets.
    pub fn stored_bytes(&self) -> u64 {
        self.memory
            .size_bytes
            .saturating_add(self.machine_state.size_bytes)
            .saturating_add(self.private_disk.size_bytes)
    }
}

pub(crate) fn directory(root: &Path, id: Uuid) -> PathBuf {
    root.join("checkpoints").join(id.to_string())
}

pub(crate) fn validate(config: &SupervisorConfig) -> io::Result<()> {
    if !matches!(config.purpose, crate::supervisor::Purpose::Application)
        || config.publisher.is_some()
    {
        return Err(unsupported(
            "checkpoints require a standalone application instance",
        ));
    }
    if !config.spec.mounts.is_empty() {
        return Err(unsupported(
            "checkpoints with named volumes are not supported",
        ));
    }
    if !config.startup_workspaces.is_empty() || !config.spec.workspaces.is_empty() {
        return Err(unsupported(
            "checkpoints with shared workspaces are not supported",
        ));
    }
    if config.private_context.is_some() || config.spec.private_network.is_some() {
        return Err(unsupported(
            "checkpoints with private-network attachments are not supported",
        ));
    }
    if !config.spec.secret_environment.is_empty() {
        return Err(unsupported(
            "checkpoints with managed-secret references are not supported",
        ));
    }
    Ok(())
}

pub(crate) fn compatibility(firecracker: &Path) -> io::Result<Compatibility> {
    let cpu = fs::read_to_string("/proc/cpuinfo")?;
    let cpu: String = cpu
        .lines()
        .filter(|line| {
            [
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
            ]
            .iter()
            .any(|prefix| line.starts_with(prefix))
        })
        .collect::<Vec<_>>()
        .join("\n");
    Ok(Compatibility {
        uid: rustix::process::geteuid().as_raw(),
        machine: fs::read_to_string("/etc/machine-id")?.trim().into(),
        architecture: std::env::consts::ARCH.into(),
        kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
            .trim()
            .into(),
        cpu_sha256: format!("{:x}", Sha256::digest(cpu.as_bytes())),
        firecracker: Artifact::inspect(firecracker)?,
    })
}

pub(crate) fn open_file(path: &Path) -> io::Result<File> {
    let file = File::from(rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(invalid("checkpoint input is not a regular file"));
    }
    Ok(file)
}
fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
fn unsupported(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, message)
}

/// Durable checkpoint lifecycle owned by the daemon's control-state actor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// Capture intent is accepted and must be reconciled with its supervisor.
    Creating,
    /// Files are published and VMM exit is confirmed; worker cleanup is pending.
    Captured,
    /// Complete checkpoint available for a later admitted restore.
    Ready,
    /// A new attempt is allocated exactly once for this accepted restore.
    Restoring {
        /// Idempotent restore request identity.
        request_id: crate::domain::RequestId,
        /// Fresh attempt authorized to load the checkpoint.
        attempt: AttemptId,
    },
    /// Failure evidence retained for inspection and cleanup.
    Failed {
        /// Diagnostic without application payloads.
        error: String,
        /// Whether the source guest confirmed that execution could continue.
        source_running: bool,
    },
    /// Deletion is accepted and file removal is being reconciled.
    Deleting,
    /// File ownership is released. The record remains an idempotency tombstone.
    Deleted,
}
impl State {
    pub(crate) fn busy(&self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Captured | Self::Restoring { .. } | Self::Deleting
        )
    }
}

/// User-visible durable checkpoint record. Live VMM observations stay in worker state.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    /// Latest operational failure without application payloads.
    pub last_error: Option<String>,
    /// Stable checkpoint identity.
    pub id: Uuid,
    /// Optional operator-selected name.
    pub name: Option<String>,
    /// Instance that owns both source and restored sessions.
    pub instance: InstanceId,
    /// Captured source attempt.
    pub source_attempt: AttemptId,
    /// Original checkpoint creation request.
    pub create_request: crate::domain::RequestId,
    /// Accepted lifecycle and latest verified result.
    pub state: State,
    /// Complete manifest, absent before publication or after deletion.
    pub manifest: Option<Manifest>,
    /// Attempts whose restore was authorized through this checkpoint.
    pub restores: Vec<AttemptId>,
}

/// Explicit create input. Creation suspends the selected instance on success.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Stable request identity preserved across retries and lost replies.
    pub request_id: crate::domain::RequestId,
    /// Name or immutable identity in the selected standalone daemon.
    pub instance: String,
    /// Optional checkpoint display name.
    pub name: Option<String>,
}

/// Explicit restore or deletion input, retried with the same request identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutationRequest {
    /// Stable request identity.
    pub request_id: crate::domain::RequestId,
}

/// Accepted source for a new restore attempt, independent of client transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreSource {
    /// Retained checkpoint selected by the operator.
    pub checkpoint: Uuid,
    /// Source attempt recorded in the immutable checkpoint manifest.
    pub source_attempt: AttemptId,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn test_checkpoint_artifact_rejects_mutation_and_symlink() -> io::Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("memory");
        fs::write(&path, b"original session memory")?;
        let artifact = Artifact::inspect(&path)?;
        artifact.verify(&path)?;
        fs::write(&path, b"modified session memory")?;
        assert_eq!(
            artifact.verify(&path).err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        let link = directory.path().join("link");
        symlink(&path, &link)?;
        assert!(artifact.verify(&link).is_err());
        Ok(())
    }
}
