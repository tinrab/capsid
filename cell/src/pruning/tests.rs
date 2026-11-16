use std::{
    os::unix::fs::MetadataExt,
    time::{Duration, Instant},
};

use cell_protocol::ContentDigest;

use super::*;
use crate::{
    domain::{InstanceSpec, ObservedState, Runtime, TransferId},
    error::Category,
    host::StateLayout,
    runtime::{Firecracker, RuntimeConfig},
    storage::{ObjectSpec, WriterKind},
    store::NewInstance,
    supervisor::{self, RuntimeMode},
    worker::DriverPaths,
};

fn setup() -> io::Result<(tempfile::TempDir, ArtifactCache)> {
    let root = tempfile::tempdir()?;
    for directory in ["artifacts", "images", "attempts", "conversions"] {
        host::private_directory(&root.path().join(directory))?;
    }
    let cache = ArtifactCache::configure(root.path(), Some(1024 * 1024))?;
    Ok((root, cache))
}

fn image(
    root: &Path,
    cache: &ArtifactCache,
) -> Result<(String, ObjectSpec), Box<dyn std::error::Error>> {
    let object = ObjectSpec {
        digest: ContentDigest::read(b"fake disk bytes".as_slice())?,
        bytes: 15,
    };
    let digest = object.digest.hex();
    let bytes = image::test_manifest(digest, digest, object.bytes, "/app");
    let id = image::content_id(&bytes);
    let (objects, metadata) = image::manifest_requirements(&id, &bytes)?;
    let writer = cache.reserve(
        TransferId::new(),
        objects,
        Some(metadata),
        WriterKind::Transfer,
    )?;
    let path = root.join("disk");
    fs::write(&path, b"fake disk bytes")?;
    writer.publish(&object, &path)?;
    image::import_manifest(root, &id, &bytes, &writer)?;
    let receipt = writer.finish()?;
    cache.lock()?.consume(receipt.transfer)?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 8192);
    Ok((id, object))
}

fn catalog(root: &Path) -> io::Result<Images> {
    Images::open(
        root.to_owned(),
        None,
        RuntimeMode::DiagnosticUnjailed,
        DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: Some(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            }),
            docker: None,
        },
        crate::preparation::BuilderConcurrency::default(),
    )
}

#[test]
fn test_retained_stopped_instance_and_orphan_supervisor_protect_artifacts()
-> Result<(), Box<dyn std::error::Error>> {
    let (root, cache) = setup()?;
    let (id, object) = image(root.path(), &cache)?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let created = store.create_instance(NewInstance::new(
        RequestId::new(),
        InstanceSpec {
            isolation: Default::default(),
            runtime: Runtime::Firecracker,
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: "stopped".to_owned(),
            image: id.clone(),
            argv: vec!["/app".to_owned()],
            environment: Default::default(),
            process: Default::default(),
            resources: Default::default(),
        },
    ))?;
    store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let mut images = catalog(root.path())?;
    let mut pruner = Controller::open(root.path())?;
    let request = PruneRequest {
        request_id: RequestId::new(),
        all: true,
    };
    pruner.start(request.clone(), &store, &images)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(
        pruner.get(request.request_id)?.state,
        PruneState::Running { .. }
    ) {
        assert!(Instant::now() < deadline);
        pruner.poll(&mut images)?;
        thread::sleep(Duration::from_millis(5));
    }
    assert!(matches!(
        pruner.get(request.request_id)?.state,
        PruneState::Complete {
            images: 0,
            artifacts: 0,
            reclaimed_bytes: 0
        }
    ));
    assert!(root.path().join("images").join(&id).exists());
    assert!(
        root.path()
            .join("artifacts")
            .join(object.digest.hex())
            .exists()
    );
    assert!(
        pruner
            .start(
                PruneRequest {
                    all: false,
                    ..request.clone()
                },
                &store,
                &images
            )
            .is_err()
    );
    assert!(matches!(
        pruner.start(request, &store, &images)?.state,
        PruneState::Complete { .. }
    ));

    // An independently owned attempt is also a root without a controller row.
    let attempt = AttemptId::new();
    let directory = root.path().attempt(attempt);
    host::private_directory(&directory)?;
    host::atomic_json(
        &directory.supervisor(),
        &SupervisorConfig {
            restricted_context: None,
            template: None,
            restore: None,
            startup_workspaces: Vec::new(),
            private_context: None,
            publisher: None,
            require_existing_disk: false,
            purpose: supervisor::Purpose::Application,
            network: Default::default(),
            instance: created.instance.id,
            attempt,
            spec: created.instance.spec,
            mode: RuntimeMode::DiagnosticUnjailed,
            runtime: RuntimeConfig::Firecracker(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            }),
        },
    )?;
    let prepared = prepare(
        root.path(),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert!(prepared.plan.images.is_empty());
    assert!(prepared.plan.artifacts.is_empty());
    Ok(())
}

#[test]
fn test_live_transfer_and_conversion_owners_prevent_collection()
-> Result<(), Box<dyn std::error::Error>> {
    let (root, cache) = setup()?;
    let (id, object) = image(root.path(), &cache)?;
    let key = crate::preparation::ConversionKey::create(
        &ContentDigest::read(b"manifest".as_slice())?,
        "assets",
    )?;
    let directory = root.path().join("conversions").join(key.hex());
    host::private_directory(&directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join("owner.lock"))?;
    lock.lock()?;
    let inode = lock.metadata()?.ino();
    host::atomic_json(
        &directory.join("ready.json"),
        &PreparedRecord {
            id: id.clone(),
            manifest: ContentDigest::read(b"manifest".as_slice())?,
            defaults: cell_protocol::image::ImageDefaults {
                entrypoint: vec!["/app".to_owned()],
                command: vec![],
                environment: Default::default(),
                working_directory: "/".to_owned(),
                user: "0".to_owned(),
                stop_signal: "SIGTERM".to_owned(),
            },
            assets: "assets".to_owned(),
            conversion: Some(key),
        },
    )?;
    let prepared = prepare(
        root.path(),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert!(prepared.plan.images.is_empty());
    assert!(prepared.plan.artifacts.is_empty());
    assert_eq!(
        cache.try_lock().err().map(|error| error.category()),
        Some(Category::Busy)
    );
    drop(prepared);
    drop(lock);

    let writer = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Transfer,
    )?;
    let prepared = prepare(
        root.path(),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert_eq!(prepared.plan.images, vec![id.clone()]);
    assert!(prepared.plan.artifacts.is_empty());
    delete(root.path(), prepared)?;
    assert!(!directory.join("ready.json").exists());
    assert_eq!(fs::metadata(directory.join("owner.lock"))?.ino(), inode);
    assert!(!root.path().join("images").join(id).exists());
    assert!(
        root.path()
            .join("artifacts")
            .join(object.digest.hex())
            .exists()
    );
    let receipt = writer.finish()?;
    cache.lock()?.consume(receipt.transfer)?;
    let state = delete(
        root.path(),
        prepare(
            root.path(),
            cache.lock()?,
            Roots::default(),
            RequestId::new(),
        )?,
    )?;
    assert!(matches!(
        state,
        PruneState::Complete {
            artifacts: 1,
            reclaimed_bytes: 4096,
            ..
        }
    ));
    Ok(())
}

#[test]
fn test_restart_resumes_partial_deletion_without_collecting_new_references()
-> Result<(), Box<dyn std::error::Error>> {
    let (root, cache) = setup()?;
    let (id, object) = image(root.path(), &cache)?;
    let store = ControllerStore::open(&root.path().controller_db())?;
    let mut images = catalog(root.path())?;
    let pruner = Controller::open(root.path())?;
    let prepared = prepare(
        root.path(),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    let request = PruneRequest {
        request_id: RequestId::new(),
        all: true,
    };
    pruner.save(
        &PruneOperation {
            request: request.clone(),
            state: PruneState::Running {
                stage: "deleting".to_owned(),
            },
        },
        Some(&prepared.plan),
    )?;
    fs::remove_dir_all(root.path().join("images").join(id))?;
    drop(prepared);
    drop(pruner);
    // An independent writer acquired a new reference after the daemon died.
    let writer = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Transfer,
    )?;
    let mut reopened = Controller::open(root.path())?;
    reopened.recover(&store, &mut images)?;
    assert!(
        root.path()
            .join("artifacts")
            .join(object.digest.hex())
            .exists()
    );
    assert!(matches!(
        reopened.get(request.request_id)?.state,
        PruneState::Complete { .. }
    ));
    writer.finish()?;
    Ok(())
}
