mod capture;
pub(crate) mod controller;
pub(crate) mod quota;
pub(crate) mod restore;

use std::{
    env::consts::ARCH,
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

pub(crate) use capture::{cancel_capture, capture};
use cell_model::{AttemptId, InstanceId, InstanceSpec, Operation, RequestId};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use crate::{
    error::{Error, Result},
    image::PreparedImage,
    runtime::{Purpose, RuntimeMode},
    supervisor::SupervisorConfig,
    versions,
};

pub const STORAGE_BUDGET: u64 = 4 * 1024 * 1024 * 1024;

pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;

const TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureFailure {
    pub version: u32,
    pub checkpoint: Uuid,
    pub source_resumed: bool,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub size_bytes: u64,

    pub sha256: String,
}

impl Artifact {
    pub(crate) fn inspect(path: &Path) -> Result<Self> {
        Self::inspect_file(open_file(path)?)
    }

    fn inspect_file(mut file: File) -> Result<Self> {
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
                return Err(Error::invalid("checkpoint file grew during verification"));
            }

            digest.update(&buffer[..count]);
        }

        if read != size_bytes {
            return Err(Error::invalid(
                "checkpoint file changed during verification",
            ));
        }
        Ok(Self {
            size_bytes,
            sha256: format!("{:x}", digest.finalize()),
        })
    }

    pub(crate) fn verify(&self, path: &Path) -> Result<()> {
        let file = open_file(path)?;
        if file.metadata()?.len() != self.size_bytes || self.sha256.len() != 64 {
            return Err(Error::invalid(
                "checkpoint file digest or size does not match",
            ));
        }

        let actual = Self::inspect_file(file)?;
        if actual.size_bytes != self.size_bytes || actual.sha256 != self.sha256 {
            return Err(Error::invalid(
                "checkpoint file digest or size does not match",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CaptureIntent {
    pub version: u32,
    pub id: Uuid,
    pub instance: InstanceId,
    pub source_attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Compatibility {
    pub uid: u32,

    pub machine: String,

    pub architecture: String,

    pub kernel: String,

    pub cpu_sha256: String,

    pub firecracker: Artifact,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub mode: RuntimeMode,

    pub version: u32,

    pub id: Uuid,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub spec: InstanceSpec,

    pub compatibility: Compatibility,

    pub memory: Artifact,

    pub machine_state: Artifact,

    pub private_disk: Artifact,

    pub kernel: Artifact,

    pub runtime: Artifact,

    pub application: Artifact,
}

impl Manifest {
    pub fn verify(&self, root: &Path, firecracker: &Path) -> Result<()> {
        if self.version != versions::STATE_RECORD
            || self.compatibility != compatibility(firecracker)?
        {
            return Err(Error::invalid(
                "checkpoint format, host, or VMM is incompatible",
            ));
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
        let prepared = PreparedImage::load(&image.join("prepared.json"))?;
        self.kernel.verify(prepared.kernel.path())?;
        self.runtime.verify(prepared.runtime.path())?;
        self.application.verify(prepared.application.path())?;
        Ok(())
    }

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

pub(crate) fn validate(config: &SupervisorConfig) -> Result<()> {
    if !matches!(config.purpose, Purpose::Application) || config.publisher.is_some() {
        return Err(Error::unsupported(
            "checkpoints require a standalone application instance",
        ));
    }

    if !config.spec.mounts.is_empty() {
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

pub(crate) fn compatibility(firecracker: &Path) -> Result<Compatibility> {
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
        architecture: ARCH.into(),
        kernel: fs::read_to_string("/proc/sys/kernel/osrelease")?
            .trim()
            .into(),
        cpu_sha256: format!("{:x}", Sha256::digest(cpu.as_bytes())),
        firecracker: Artifact::inspect(firecracker)?,
    })
}

pub(crate) fn open_file(path: &Path) -> Result<File> {
    let file = File::from(rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(Error::invalid("checkpoint input is not a regular file"));
    }
    Ok(file)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,

    Captured,

    Ready,

    Restoring {
        request_id: RequestId,

        attempt: AttemptId,
    },

    Failed {
        error: String,

        source_running: bool,
    },

    Deleting,

    Deleted,
}

impl State {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Creating => "creating",
            Self::Captured => "captured",
            Self::Ready => "ready",
            Self::Restoring { .. } => "restoring",
            Self::Failed { .. } => "failed",
            Self::Deleting => "deleting",
            Self::Deleted => "deleted",
        }
    }

    pub(crate) fn busy(&self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Captured | Self::Restoring { .. } | Self::Deleting
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub last_error: Option<String>,

    pub id: Uuid,

    pub name: Option<String>,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub create_request: RequestId,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub restores: Vec<AttemptId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub name: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RestoreReply {
    pub checkpoint: Checkpoint,

    pub operation: Operation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestoreSource {
    pub checkpoint: Uuid,

    pub source_attempt: AttemptId,
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use cell_model::Category;

    use super::*;

    #[test]
    fn test_checkpoint_artifact_rejects_mutation_and_symlink() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("memory");
        fs::write(&path, b"original session memory")?;
        let artifact = Artifact::inspect(&path)?;
        artifact.verify(&path)?;
        fs::write(&path, b"modified session memory")?;
        assert_eq!(
            artifact.verify(&path).err().map(|error| error.category()),
            Some(Category::InvalidInput)
        );
        let link = directory.path().join("link");
        symlink(&path, &link)?;
        assert!(artifact.verify(&link).is_err());
        Ok(())
    }
}
