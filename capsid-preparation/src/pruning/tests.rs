use std::{
    os::unix::fs::MetadataExt,
    time::{Duration, Instant},
};

use capsid_artifact::{
    WriterKind,
    testing::{configure, publish_image},
};
use capsid_authority::Authority;
use capsid_core::{Category, files, testing::Result, units::MIB};
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, ObservedState, Runtime, RuntimeMode, TransferId,
    image::{ConversionKey, ObjectSpec},
};
use capsid_protocol::image::ImageDefaults;
use capsid_runtime::{Firecracker, Purpose, RuntimeConfig};
use capsid_store::{NewInstance, testing::valid_name};

use super::*;
use crate::BuilderConcurrency;

fn setup() -> Result<(tempfile::TempDir, ArtifactCache)> {
    let root = tempfile::tempdir()?;
    for directory in [
        StateRoot::new(root.path()).attempts(),
        StateRoot::new(root.path()).conversions(),
    ] {
        files::private_directory(&directory)?;
    }
    let cache = configure(&StateRoot::new(root.path()), Some(MIB))?;
    Ok((root, cache))
}

fn image(root: &StateRoot, cache: &ArtifactCache) -> Result<(ContentDigest, ObjectSpec)> {
    let published = publish_image(root, cache, b"fake disk bytes", "/app")?;
    assert_eq!(cache.lock()?.usage()?.used_bytes, 8192);
    Ok(published)
}

fn catalog(root: &StateRoot) -> Result<Controller> {
    Ok(Controller::open(
        root,
        RuntimeMode::DiagnosticUnjailed,
        capsid_runtime::testing::drivers(),
        None,
        BuilderConcurrency::default(),
    )?)
}

#[test]
fn test_retained_stopped_instance_and_orphan_supervisor_protect_artifacts() -> Result {
    let (root, cache) = setup()?;
    let (id, object) = image(&StateRoot::new(root.path()), &cache)?;
    let mut store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let created = store.create_instance(NewInstance::new(
        RequestId::new(),
        InstanceSpec {
            lifetime_ms: None,
            isolation: Default::default(),
            runtime: Runtime::Firecracker,
            workspaces: Vec::new(),
            private_network: None,
            secrets: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            bundles: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            script_host: false,
            events: Default::default(),
            name: valid_name("stopped"),
            image: id.clone(),
            argv: vec!["/app".to_owned()],
            environment: Default::default(),
            process: Default::default(),
            resources: Default::default(),
            identity: Default::default(),
            placement: Default::default(),
            priority: Default::default(),
            preemptible: false,
        },
    ))?;
    store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let mut images = catalog(&StateRoot::new(root.path()))?;
    let mut pruner = Pruner::open(&StateRoot::new(root.path()))?;
    let request = PruneRequest {
        request_id: RequestId::new(),
        all: true,
    };
    pruner.start(request.clone(), &store, &images)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(
        pruner.find(request.request_id)?.state,
        State::Running { .. }
    ) {
        assert!(Instant::now() < deadline);
        pruner.poll(&mut images)?;
        thread::sleep(Duration::from_millis(5));
    }
    assert!(matches!(
        pruner.find(request.request_id)?.state,
        State::Complete {
            images: 0,
            artifacts: 0,
            reclaimed_bytes: 0
        }
    ));
    assert!(StateRoot::new(root.path()).image(&id).exists());
    assert!(
        StateRoot::new(root.path())
            .artifact(&object.digest)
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
        State::Complete { .. }
    ));

    // An independently owned attempt is also a root without a controller row.
    let attempt = AttemptId::new();
    let directory = StateRoot::new(root.path()).attempt(attempt);
    files::private_directory(&directory)?;
    capsid_host::atomic_json(
        &directory.supervisor(),
        &SupervisorConfig {
            restricted_context: None,
            restore: None,
            startup_workspaces: Vec::new(),
            private_context: None,
            publisher: None,
            require_existing_disk: false,
            purpose: Purpose::Application,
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
        &StateRoot::new(root.path()),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert!(prepared.plan.images.is_empty());
    assert!(prepared.plan.artifacts.is_empty());
    Ok(())
}

#[test]
fn test_live_transfer_and_conversion_owners_prevent_collection() -> Result {
    let (root, cache) = setup()?;
    let (id, object) = image(&StateRoot::new(root.path()), &cache)?;
    let key = ConversionKey::create(&ContentDigest::read(b"manifest".as_slice())?, "assets")?;
    let directory = StateRoot::new(root.path()).conversion(&key);
    files::private_directory(&directory)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(directory.join(OWNER_LOCK))?;
    lock.lock()?;
    let inode = lock.metadata()?.ino();
    capsid_host::atomic_json(
        &directory.join(READY_RECORD),
        &PreparedRecord {
            id: id.clone(),
            manifest: ContentDigest::read(b"manifest".as_slice())?,
            defaults: ImageDefaults {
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
        &StateRoot::new(root.path()),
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
        &StateRoot::new(root.path()),
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert_eq!(prepared.plan.images, vec![id.clone()]);
    assert!(prepared.plan.artifacts.is_empty());
    delete(&StateRoot::new(root.path()), prepared)?;
    assert!(!directory.join(READY_RECORD).exists());
    assert_eq!(fs::metadata(directory.join(OWNER_LOCK))?.ino(), inode);
    assert!(!StateRoot::new(root.path()).image(&id).exists());
    assert!(
        StateRoot::new(root.path())
            .artifact(&object.digest)
            .exists()
    );
    let receipt = writer.finish()?;
    cache.lock()?.consume(receipt.transfer)?;
    let state = delete(
        &StateRoot::new(root.path()),
        prepare(
            &StateRoot::new(root.path()),
            cache.lock()?,
            Roots::default(),
            RequestId::new(),
        )?,
    )?;
    assert!(matches!(
        state,
        State::Complete {
            artifacts: 1,
            reclaimed_bytes: 4096,
            ..
        }
    ));
    Ok(())
}

#[test]
fn test_restart_resumes_partial_deletion_without_collecting_new_references() -> Result {
    let (root, cache) = setup()?;
    let (id, object) = image(&StateRoot::new(root.path()), &cache)?;
    let store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let mut images = catalog(&StateRoot::new(root.path()))?;
    let pruner = Pruner::open(&StateRoot::new(root.path()))?;
    let prepared = prepare(
        &StateRoot::new(root.path()),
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
            state: State::Running {
                stage: Stage::Deleting,
            },
        },
        Some(&prepared.plan),
    )?;
    fs::remove_dir_all(StateRoot::new(root.path()).image(&id))?;
    drop(prepared);
    drop(pruner);
    // An independent writer acquired a new reference after the daemon died.
    let writer = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Transfer,
    )?;
    let mut reopened = Pruner::open(&StateRoot::new(root.path()))?;
    reopened.recover(&store, &mut images)?;
    assert!(
        StateRoot::new(root.path())
            .artifact(&object.digest)
            .exists()
    );
    assert!(matches!(
        reopened.find(request.request_id)?.state,
        State::Complete { .. }
    ));
    writer.finish()?;
    Ok(())
}
