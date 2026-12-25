use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
};

use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, CheckpointId, InstanceId, ProjectId, RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest, SealedFiles},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_store::testing::spec;
use capsid_transfer::{EXTENT_BYTES, MANIFEST};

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
    let manifest = Manifest {
        mode: RuntimeMode::Confined,
        version: versions::CHECKPOINT,
        id,
        project: ProjectId::DEFAULT,
        instance: InstanceId::new(),
        source_attempt: AttemptId::new(),
        spec: spec("source"),
        compatibility: Compatibility {
            uid: 0,
            architecture: "x86_64".into(),
            kernel: "6.1".into(),
            cpu_digest: ContentDigest::of(b"cpu"),
            firecracker: artifact(b"vmm"),
        },
        kernel: artifact(b"kernel"),
        runtime: artifact(b"runtime"),
        application: artifact(b"application"),
        sealed: Some(SealedFiles {
            memory: artifact(&fs::read(folder.join("memory"))?),
            machine_state: artifact(b"vcpu state"),
            private_disk: artifact(b"filesystem"),
            volumes: Vec::new(),
        }),
        left_volumes: Vec::new(),
    };
    fs::write(folder.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    Ok(manifest)
}
