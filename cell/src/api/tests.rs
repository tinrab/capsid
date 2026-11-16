use std::fs;

use super::*;
use crate::{
    api::control::dispatch,
    domain::{NamedCreation, ObservedState, ResourceLimits, Runtime},
    host::StateLayout,
    preparation::ImageJobs,
    pruning::Pruner,
    pull::PullJobs,
    runtime::Firecracker,
    store::{ControllerStore, Creation},
    worker::{DriverPaths, Worker},
};

#[test]
fn test_creation_retry_does_not_require_artifacts_to_still_exist()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let paths = DriverPaths {
        cell: "/unused/cell".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    };
    let mut worker = Worker::open(root.clone(), RuntimeMode::DiagnosticUnjailed, paths.clone())?;
    let mut images = ImageJobs::open(
        root.clone(),
        None,
        RuntimeMode::DiagnosticUnjailed,
        paths.clone(),
        BuilderConcurrency::default(),
    )?;
    let mut management = crate::management::Jobs::open(
        &root,
        RuntimeMode::DiagnosticUnjailed,
        paths,
        None,
        crate::management::Recovery::Release,
    )?;
    let mut store = ControllerStore::open(&root.controller_db())?;
    ArtifactCache::configure(&root, None)?;
    let mut pruner = Pruner::open(&root)?;
    let mut pulls = PullJobs::open(&root, Default::default())?;
    let request_id = RequestId::new();
    let spec = InstanceSpec {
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
        name: "retry".to_owned(),
        image: "a".repeat(64),
        argv: vec!["/echo".to_owned()],
        env: Default::default(),
        process: Default::default(),
        resources: ResourceLimits::default(),
    };
    let original = store.create(request_id, spec.clone())?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    let result = dispatch(
        Action::Create(
            CreateRequest {
                worker: None,
                request_id,
                spec: spec.clone(),
            },
            None,
        ),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )
    .map_err(|error| io::Error::other(error.1))?;
    let retry: Creation = serde_json::from_value(result)?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert!(
        dispatch(
            Action::Create(
                CreateRequest {
                    worker: None,
                    request_id: RequestId::new(),
                    spec
                },
                None
            ),
            &root,
            &mut worker,
            &mut store,
            &mut images,
            &mut pruner,
            &mut pulls,
            &mut management,
            None,
        )
        .is_err()
    );
    assert!(store.list()?.is_empty());
    assert!(fs::read_dir(root.attempts())?.next().is_none());

    let request_id = RequestId::new();
    let run = RunSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        template: None,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        readiness: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: "named-retry".to_owned(),
        image: "alias-no-longer-present".to_owned(),
        pull_policy: Default::default(),
        argv: Vec::new(),
        entrypoint: None,
        environment: Default::default(),
        working_directory: None,
        user: None,
        stop_signal: None,
        resources: ResourceLimits::default(),
    };
    let original = store.create_run(
        request_id,
        NamedCreation {
            run: run.clone(),
            manifest: cell_protocol::ContentDigest::read(b"manifest".as_slice())?,
        },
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
            name: run.name.clone(),
            image: "b".repeat(64),
            argv: vec!["/app".to_owned()],
            env: Default::default(),
            process: Default::default(),
            resources: run.resources.clone(),
        },
    )?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    // A live prune owns accounting, and neither the alias nor image exists.
    let _guard = ArtifactCache::open(&root).lock()?;
    let value = dispatch(
        Action::Run(RunRequest {
            worker: None,
            request_id,
            run: run.clone(),
        }),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )
    .map_err(|error| io::Error::other(error.1))?;
    let retry: Creation = serde_json::from_value(value)?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    let busy = dispatch(
        Action::Run(RunRequest {
            worker: None,
            request_id: RequestId::new(),
            run: run.clone(),
        }),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    );
    assert!(matches!(
        busy,
        Err(ApiError(StatusCode::SERVICE_UNAVAILABLE, _))
    ));
    let changed = RunSpec {
        template: None,
        restart: Default::default(),
        egress: Default::default(),
        published_ports: Vec::new(),
        image: "a different alias".to_owned(),
        ..run
    };
    let conflict = dispatch(
        Action::Run(RunRequest {
            worker: None,
            request_id,
            run: changed,
        }),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    );
    assert!(matches!(conflict, Err(ApiError(StatusCode::CONFLICT, _))));
    assert!(store.list()?.is_empty());
    Ok(())
}
