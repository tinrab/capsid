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
    InstanceSpec, ObservedState, Runtime, RuntimeMode, Standby, TransferId,
    image::{ConversionKey, ObjectSpec},
    time::UnixMillis,
};
use capsid_protocol::image::ImageDefaults;
use capsid_runtime::{
    Purpose, RuntimeConfig,
    firecracker::{Firecracker, Guest, GuestBundle},
    testing,
};
use capsid_store::testing::{new_instance, valid_name};

use super::*;
use crate::BuilderConcurrency;

fn setup() -> Result<(tempfile::TempDir, ArtifactCache)> {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    for directory in [state.attempts(), state.conversions()] {
        files::private_directory(&directory)?;
    }
    let cache = configure(&state, Some(MIB))?;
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
        RuntimeMode::Confined,
        testing::drivers(),
        None,
        BuilderConcurrency::default(),
    )?)
}

#[test]
fn test_retained_stopped_instance_and_orphan_supervisor_protect_artifacts() -> Result {
    let (root, cache) = setup()?;
    let state_root = StateRoot::new(root.path());
    let (id, object) = image(&state_root, &cache)?;
    let mut store = ControllerStore::open(&Authority::isolated(&state_root.controller_db())?)?;
    let created = store.create_instance(new_instance(
        RequestId::new(),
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
        UnixMillis::now(),
    )?;
    let mut images = catalog(&state_root)?;
    let mut pruner = Pruner::open(&state_root)?;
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
    assert!(state_root.image(&id).exists());
    assert!(state_root.artifact(&object.digest).exists());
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
    let directory = state_root.attempt(attempt);
    files::private_directory(&directory)?;
    capsid_host::atomic_json(
        &directory.supervisor(),
        &SupervisorConfig {
            gpus: None,
            restricted_context: None,
            restore: None,
            startup_workspaces: Vec::new(),
            private_context: None,
            publisher: None,
            require_existing_disk: false,
            purpose: Purpose::Application,
            network: Default::default(),
            network_mib: 8,
            project: created.instance.project,
            instance: created.instance.id,
            attempt,
            spec: created.instance.spec,
            lifetime_ends: None,
            mode: RuntimeMode::Confined,
            runtime: RuntimeConfig::Firecracker(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: None,
                guest: Guest::new(GuestBundle {
                    kernel: ContentDigest::of(b"kernel"),
                    runtime: ContentDigest::of(b"runtime"),
                }),
            }),
        },
    )?;
    let prepared = prepare(
        &state_root,
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert_eq!(prepared.plan.images, [] as [ContentDigest; 0]);
    assert_eq!(prepared.plan.artifacts, [] as [ContentDigest; 0]);
    Ok(())
}

#[test]
fn test_live_transfer_and_conversion_owners_prevent_collection() -> Result {
    let (root, cache) = setup()?;
    let state_root = StateRoot::new(root.path());
    let (id, object) = image(&state_root, &cache)?;
    let key = ConversionKey::create(&ContentDigest::read(b"manifest".as_slice())?, "assets")?;
    let directory = state_root.conversion(&key);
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
            stored_mib: 1,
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
        &state_root,
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert_eq!(prepared.plan.images, [] as [ContentDigest; 0]);
    assert_eq!(prepared.plan.artifacts, [] as [ContentDigest; 0]);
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
        &state_root,
        cache.lock()?,
        Roots::default(),
        RequestId::new(),
    )?;
    assert_eq!(prepared.plan.images, vec![id.clone()]);
    assert_eq!(prepared.plan.artifacts, [] as [ContentDigest; 0]);
    delete(&state_root, prepared)?;
    assert!(!directory.join(READY_RECORD).exists());
    assert_eq!(fs::metadata(directory.join(OWNER_LOCK))?.ino(), inode);
    assert!(!state_root.image(&id).exists());
    assert!(state_root.artifact(&object.digest).exists());
    let receipt = writer.finish()?;
    cache.lock()?.consume(receipt.transfer)?;
    let state = delete(
        &state_root,
        prepare(
            &state_root,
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
    let state_root = StateRoot::new(root.path());
    let (id, object) = image(&state_root, &cache)?;
    let store = ControllerStore::open(&Authority::isolated(&state_root.controller_db())?)?;
    let mut images = catalog(&state_root)?;
    let pruner = Pruner::open(&state_root)?;
    let prepared = prepare(
        &state_root,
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
    fs::remove_dir_all(state_root.image(&id))?;
    drop(prepared);
    drop(pruner);
    // An independent writer acquired a new reference after the daemon died.
    let writer = cache.reserve(
        TransferId::new(),
        vec![object.clone()],
        None,
        WriterKind::Transfer,
    )?;
    let mut reopened = Pruner::open(&state_root)?;
    reopened.recover(&store, &mut images)?;
    assert!(state_root.artifact(&object.digest).exists());
    assert!(matches!(
        reopened.find(request.request_id)?.state,
        State::Complete { .. }
    ));
    writer.finish()?;
    Ok(())
}
