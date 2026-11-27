use std::fs;

use cell_model::{
    Category, Launch, NamedCreation, ObservedState, OperationKind, Resources, Runtime, Source,
};

use super::*;
use crate::{
    api::{
        control::{
            Owners, Request, execute,
            instances::{Create, Run},
        },
        pools::Pending,
    },
    host::StateLayout,
    preparation::Images,
    pruning, pull,
    runs::RunResponse,
    store::{ControllerStore, NewInstance},
    testing,
};

#[expect(
    clippy::too_many_arguments,
    reason = "Mirror the control owners the API actor lends each request."
)]
fn dispatch<R: Request>(
    request: R,
    root: &std::path::Path,
    worker: &mut crate::worker::Worker,
    store: &mut ControllerStore,
    images: &mut Images,
    pruner: &mut pruning::Controller,
    pulls: &mut pull::Controller,
    management: &mut management::Controller,
    secret_key: Option<&crate::secrets::HostKey>,
) -> Result<R::Reply> {
    execute(
        request,
        Owners {
            root,
            worker,
            store,
            images,
            pruner,
            pulls,
            management,
            pool_claims: &mut Pending::default(),
            secret_key,
        },
    )
}

#[test]
fn test_creation_retry_does_not_require_artifacts_to_still_exist() -> testing::Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let paths = testing::driver_paths();
    let mut worker = testing::worker(&root)?;
    let mut images = Images::open(
        root.clone(),
        None,
        RuntimeMode::DiagnosticUnjailed,
        paths.clone(),
        BuilderConcurrency::default(),
    )?;
    let mut management = management::Controller::open(
        &root,
        RuntimeMode::DiagnosticUnjailed,
        paths,
        None,
        Disposal::Release,
    )?;
    let mut store = ControllerStore::open(&root.controller_db())?;
    ArtifactCache::configure(&root, None)?;
    let mut pruner = pruning::Controller::open(&root)?;
    let mut pulls = pull::Controller::open(&root, Default::default())?;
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
        name: testing::valid_name("retry"),
        image: crate::testing::image_id('a'),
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
        Create {
            request: CreateRequest {
                worker: None,
                request_id,
                spec: spec.clone(),
            },
            transfer: None,
        },
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )?;
    let retry = result;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert!(
        dispatch(
            Create {
                request: CreateRequest {
                    worker: None,
                    request_id: RequestId::new(),
                    spec,
                },
                transfer: None,
            },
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
        name: testing::valid_name("named-retry"),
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
                image: crate::testing::image_id('b'),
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
        Run {
            request: RunRequest {
                worker: None,
                request_id,
                run: run.clone(),
            },
        },
        &root,
        &mut worker,
        &mut store,
        &mut images,
        &mut pruner,
        &mut pulls,
        &mut management,
        None,
    )?;
    let RunResponse::Created(retry) = value else {
        panic!("a replayed run answers with its creation");
    };
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    let busy = dispatch(
        Run {
            request: RunRequest {
                worker: None,
                request_id: RequestId::new(),
                run: run.clone(),
            },
        },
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
        Run {
            request: RunRequest {
                worker: None,
                request_id,
                run: changed,
            },
        },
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
