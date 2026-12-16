use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{Seek, SeekFrom, Write},
    sync::atomic::{AtomicUsize, Ordering},
};

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, CheckpointId, InstanceId, InstanceSpec, ProjectId, Runtime, RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest},
    versions,
};
use capsid_protocol::ContentDigest;
use capsid_store::testing::valid_name;
use capsid_transfer::{EXTENT_BYTES, FETCHED, MANIFEST, Retention, Step};

use crate::transfer::{FILES, discard, fetch, present, read, receive, sweep, upload};

fn spec() -> InstanceSpec {
    InstanceSpec {
        datasets: Vec::new(),
        tags: Default::default(),
        image_mib: 0,
        lifetime_ms: None,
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

fn artifact(bytes: &[u8]) -> Artifact {
    Artifact {
        size_bytes: capsid_core::len_u64(bytes.len()),
        digest: ContentDigest::of(bytes),
    }
}

// Writes a captured checkpoint whose memory file is mostly a hole.
fn captured(root: &StateRoot) -> Result<Manifest> {
    let id = CheckpointId::new();
    let folder = root.checkpoint(id);
    fs::create_dir_all(&folder)?;
    let mut memory = File::create(folder.join("memory"))?;
    memory.seek(SeekFrom::Start(3 * capsid_core::len_u64(EXTENT_BYTES)))?;
    memory.write_all(b"heap")?;
    memory.set_len(6 * capsid_core::len_u64(EXTENT_BYTES))?;
    fs::write(folder.join("machine"), b"vcpu state")?;
    fs::write(folder.join("private.ext4"), b"filesystem")?;
    let manifest = Manifest {
        mode: RuntimeMode::DiagnosticUnjailed,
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
    };
    fs::write(folder.join(MANIFEST), serde_json::to_vec(&manifest)?)?;
    Ok(manifest)
}

fn same_files(left: &StateRoot, right: &StateRoot, id: CheckpointId) -> Result<bool> {
    for name in FILES.into_iter().chain([MANIFEST]) {
        if fs::read(left.checkpoint(id).join(name))? != fs::read(right.checkpoint(id).join(name))? {
            return Ok(false);
        }
    }
    Ok(true)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_a_checkpoint_uploads_to_a_controller_and_a_worker_fetches_it() -> Result {
    let (worker, controller, other) = (
        tempfile::tempdir()?,
        tempfile::tempdir()?,
        tempfile::tempdir()?,
    );
    let manifest = captured(&StateRoot::new(worker.path()))?;
    let id = manifest.id;
    let steps = AtomicUsize::new(0);
    upload(&StateRoot::new(worker.path()), id, |step| {
        steps.fetch_add(1, Ordering::Relaxed);
        let result = receive(&StateRoot::new(controller.path()), &manifest, step);
        async move { result }
    })
    .await?;
    assert!(present(&StateRoot::new(controller.path()), id));
    assert!(same_files(
        &StateRoot::new(worker.path()),
        &StateRoot::new(controller.path()),
        id
    )?);
    // Begin, a hole, the data, and a hole of the memory file, one extent for
    // each small file, and finish.
    assert_eq!(steps.load(Ordering::Relaxed), 7);
    // Another upload of a published checkpoint stops at its first step.
    upload(&StateRoot::new(worker.path()), id, |step| {
        let result = receive(&StateRoot::new(controller.path()), &manifest, step);
        async move { result }
    })
    .await?;

    fetch(
        &StateRoot::new(other.path()),
        id,
        Some(&manifest),
        Retention::Sweep,
        |part, offset| {
            let result = read(&StateRoot::new(controller.path()), id, &part, offset);
            async move { result }
        },
    )
    .await?;
    assert!(same_files(
        &StateRoot::new(controller.path()),
        &StateRoot::new(other.path()),
        id
    )?);
    let other = StateRoot::new(other.path());
    assert!(other.checkpoint(id).join(FETCHED).is_file());
    assert_eq!(sweep(&other, &BTreeSet::from([id]))?, 0);
    assert!(present(&other, id));
    assert_eq!(sweep(&other, &BTreeSet::new())?, 1);
    assert!(!present(&other, id));

    discard(&StateRoot::new(controller.path()), id)?;
    assert!(!present(&StateRoot::new(controller.path()), id));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_an_upload_that_skips_its_beginning_or_differs_from_the_record_is_refused() -> Result {
    let (worker, controller) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let state_root = StateRoot::new(controller.path());
    let state = StateRoot::new(worker.path());
    let manifest = captured(&state)?;
    assert!(receive(&state_root, &manifest, Step::Finish).is_err());
    let mut other = manifest.clone();
    other.private_disk = artifact(b"another filesystem");
    let bytes = serde_json::to_vec(&manifest)?;
    assert!(receive(&state_root, &other, Step::Begin { manifest: bytes }).is_err());
    // A copy whose files differ from the record's manifest is not published.
    let failed = upload(&state, manifest.id, |step| {
        let result = receive(&state_root, &other, step);
        async move { result }
    })
    .await;
    assert!(failed.is_err());
    assert!(!present(&state_root, manifest.id));
    Ok(())
}
