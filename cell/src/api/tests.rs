use std::fs;

use cell_model::{
    Category, InstanceSpec, Launch, NamedCreation, ObservedState, OperationKind, RequestId,
    Resources, Runtime, RunSpec, Source,
    api::{CreateRequest, RunRequest},
};

use super::*;
use crate::{
    api::control::instances::{Create, Run},
    controller::{Core, Request, execute},
    host::StateLayout,
    runs::RunResponse,
    store::NewInstance,
    testing,
};

fn dispatch<R: Request>(request: R, core: &mut Core) -> Result<R::Reply> {
    execute(request, core.context()?)
}

#[test]
fn test_creation_retry_does_not_require_artifacts_to_still_exist() -> testing::Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let mut core = testing::core(&root)?;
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
    let original = core.store.create_instance(NewInstance::new(request_id, spec.clone()))?;
    core.store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    core.store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    core.store.observe_instance(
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
        &mut core,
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
            &mut core,
        )
        .is_err()
    );
    assert!(core.store.list_instances()?.is_empty());
    assert!(fs::read_dir(root.attempts())?.next().is_none());

    let request_id = RequestId::new();
    let run = RunSpec {
        name: testing::valid_name("named-retry"),
        auto_remove: false,
        launch: Launch::new(Source::Image("alias-no-longer-present".to_owned())),
    };
    let original = core.store.create_instance(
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
    core.store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    core.store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    core.store.observe_instance(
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
        &mut core,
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
        &mut core,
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
        &mut core,
    );
    assert!(conflict.is_err_and(|error| error.category() == Category::Conflict));
    assert!(core.store.list_instances()?.is_empty());
    Ok(())
}
