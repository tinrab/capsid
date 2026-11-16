use std::fs;

use super::*;
use crate::{
    api::{Action, InstanceAction, control::dispatch},
    domain::{Launch, NamedCreation, ObservedState, OperationKind, Resources, Runtime, Source},
    error::Category,
    host::StateLayout,
    preparation::ImageJobs,
    pruning::Pruner,
    pull::PullJobs,
    runtime::Firecracker,
    store::{ControllerStore, Creation, NewInstance},
    worker::{DriverPaths, Worker, WorkerConfig},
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
    let mut worker = Worker::open(WorkerConfig::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        paths.clone(),
    ))?;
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
        environment: Default::default(),
        process: Default::default(),
        resources: Resources::default(),
    };
    let original = store.create_instance(NewInstance::new(request_id, spec.clone()))?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    let result = dispatch(
        Action::Instance(InstanceAction::Create {
            request: CreateRequest {
                worker: None,
                request_id,
                spec: spec.clone(),
            },
            transfer: None,
        }),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )?;
    let retry: Creation = serde_json::from_value(result)?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert!(
        dispatch(
            Action::Instance(InstanceAction::Create {
                request: CreateRequest {
                    worker: None,
                    request_id: RequestId::new(),
                    spec
                },
                transfer: None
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
        .is_err()
    );
    assert!(store.list_instances()?.is_empty());
    assert!(fs::read_dir(root.attempts())?.next().is_none());

    let request_id = RequestId::new();
    let run = RunSpec {
        name: "named-retry".to_owned(),
        auto_remove: false,
        launch: Launch::new(Source::Image("alias-no-longer-present".to_owned())),
    };
    let original = store.create_instance(
        NewInstance::new(
            request_id,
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
                environment: Default::default(),
                process: Default::default(),
                resources: run.launch.resources.clone(),
            },
        )
        .run(NamedCreation {
            run: run.clone(),
            manifest: cell_protocol::ContentDigest::read(b"manifest".as_slice())?,
        }),
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    // A live prune owns accounting, and neither the alias nor image exists.
    let _guard = ArtifactCache::open(&root).lock()?;
    let value = dispatch(
        Action::Instance(InstanceAction::Run {
            request: RunRequest {
                worker: None,
                request_id,
                run: run.clone(),
            },
        }),
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )?;
    let retry: Creation = serde_json::from_value(value)?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    let busy = dispatch(
        Action::Instance(InstanceAction::Run {
            request: RunRequest {
                worker: None,
                request_id: RequestId::new(),
                run: run.clone(),
            },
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
    assert!(busy.is_err_and(|error| error.category() == Category::Busy));
    let mut changed = run.clone();
    changed.launch.source = Source::Image("a different alias".to_owned());
    let conflict = dispatch(
        Action::Instance(InstanceAction::Run {
            request: RunRequest {
                worker: None,
                request_id,
                run: changed,
            },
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
    assert!(conflict.is_err_and(|error| error.category() == Category::Conflict));
    assert!(store.list_instances()?.is_empty());
    Ok(())
}
