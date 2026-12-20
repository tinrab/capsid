use std::{
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
};

use capsid_core::{len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, CheckpointId, InstanceId, InstanceSpec, ProjectId, Runtime, RuntimeMode, Standby,
    checkpoint::{Artifact, Compatibility, Manifest},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_store::testing::valid_name;
use capsid_transfer::{EXTENT_BYTES, MANIFEST};

pub(crate) fn spec() -> InstanceSpec {
    InstanceSpec {
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secrets: Default::default(),
        ledgers: Default::default(),
        buckets: Default::default(),
        kms: Default::default(),
        ca: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        bundles: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        exposed_ports: Vec::new(),
        events: Default::default(),
        functions: Default::default(),
        durables: Default::default(),
        name: valid_name("source"),
        image: ContentDigest::of(b"image"),
        argv: vec!["/app".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Default::default(),
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
    }
}

pub(crate) fn artifact(bytes: &[u8]) -> Artifact {
    Artifact {
        size_bytes: len_u64(bytes.len()),
        digest: ContentDigest::of(bytes),
    }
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
        spec: spec(),
        compatibility: Compatibility {
            uid: 0,
            architecture: "x86_64".into(),
            kernel: "6.1".into(),
            cpu_digest: ContentDigest::of(b"cpu"),
            firecracker: artifact(b"vmm"),
        },
        memory: artifact(&fs::read(folder.join("memory"))?),
        machine_state: artifact(b"vcpu state"),
        private_disk: artifact(b"filesystem"),
        kernel: artifact(b"kernel"),
        runtime: artifact(b"runtime"),
        application: artifact(b"application"),
        volumes: Vec::new(),
        left_volumes: Vec::new(),
    };
    fs::write(folder.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    Ok(manifest)
}
