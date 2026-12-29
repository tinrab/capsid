use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    path::Path,
};

use capsid_core::{len_u64, testing::Result};
use capsid_host::{StateRoot, secret::SealingKey};
use capsid_model::{
    AttemptId, CheckpointId, InstanceId, ProjectId, RuntimeMode,
    checkpoint::{Artifact, Attached, Compatibility, Manifest, Programs, SealedFiles},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::firecracker::{PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY};
use capsid_store::testing::spec;
use capsid_transfer::{EXTENT_BYTES, MANIFEST, inspect_sealed};

use crate::keys;

pub(crate) fn artifact(bytes: &[u8]) -> Artifact {
    Artifact {
        size_bytes: len_u64(bytes.len()),
        digest: ContentDigest::of(bytes),
    }
}

pub(crate) fn sealed_memory(manifest: &mut Manifest) -> Result<&mut Artifact> {
    let sealed = manifest.sealed.as_mut().ok_or("no sealed files")?;
    Ok(&mut sealed.memory)
}

// Seals the plain file `name` of a checkpoint's folder in its place.
pub(crate) fn seal_captured(id: CheckpointId, folder: &Path, name: &str) -> Result<Artifact> {
    let (plain, sealed) = (folder.join("plain"), folder.join(name));
    fs::rename(&sealed, &plain)?;
    keys::seal(
        &SealingKey::from_bytes(&[5; 32])?,
        keys::binding(id, name)?,
        &plain,
        &sealed,
        None,
    )?;
    fs::remove_file(plain)?;
    Ok(inspect_sealed(&sealed)?)
}

// Writes a captured checkpoint whose memory file is mostly a hole.
pub(crate) fn captured(root: &StateRoot) -> Result<Manifest> {
    let id = CheckpointId::new();
    let folder = root.checkpoint(id);
    fs::create_dir_all(&folder)?;
    let mut memory = File::create(folder.join("memory"))?;
    memory.seek(SeekFrom::Start(3 * len_u64(EXTENT_BYTES)))?;
    memory.write_all(b"heap")?;
    memory.set_len(6 * len_u64(EXTENT_BYTES))?;
    fs::write(folder.join("machine"), b"vcpu state")?;
    fs::write(folder.join("private.ext4"), b"filesystem")?;
    let memory = seal_captured(id, &folder, SNAPSHOT_MEMORY)?;
    let machine = seal_captured(id, &folder, SNAPSHOT_MACHINE)?;
    let private_disk = seal_captured(id, &folder, PRIVATE_DISK)?;
    let manifest = Manifest {
        mode: RuntimeMode::Confined,
        version: versions::CHECKPOINT,
        id,
        project: ProjectId::DEFAULT,
        instance: InstanceId::new(),
        source_attempt: AttemptId::new(),
        spec: spec("source"),
        compatibility: Compatibility {
            architecture: "x86_64".into(),
            cpu_digest: ContentDigest::of(b"cpu"),
            programs: Programs::Firecracker {
                host_kernel: "6.1".into(),
                vmm: artifact(b"vmm"),
            },
        },
        attached: Attached::Firecracker {
            kernel: artifact(b"kernel"),
            runtime_disk: artifact(b"runtime"),
            application: artifact(b"application"),
        },
        sealed: Some(SealedFiles {
            memory,
            used_memory_bytes: 0,
            state: vec![machine],
            private_disk,
            volumes: Vec::new(),
        }),
        left_volumes: Vec::new(),
    };
    fs::write(folder.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    Ok(manifest)
}
