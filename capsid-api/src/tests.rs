use std::fs;

use capsid_artifact::ArtifactCache;
use capsid_controller::{Core, Request, execute};
use capsid_core::{Category, testing::Result};
use capsid_egress::{
    access::{Definition, Destination, Operation},
    grants::{
        self, Action, Handle, Issue, OperationFilter, OperationState, Outcome, Reply, Scope, Target,
    },
};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    EgressPolicy, InstanceSpec, Launch, NamedCreation, NodeId, ObservedState, OperationKind,
    RequestId, RunSpec, Valid,
    api::{CreateRequest, Creation, RunRequest},
    run::RunResponse,
};
use capsid_store::NewInstance;
use capsid_worker_journal::WorkerJournal;
use serde_json::json;

use crate::control::{
    egress::{InspectGrant, Local, Operations, Status},
    instances::{Create, Run},
};

fn dispatch<R: Request>(request: R, core: &mut Core) -> Result<R::Reply, Error> {
    execute(request, core.context()?)
}

fn remove(core: &mut Core, created: &Creation) -> Result<(), Error> {
    core.store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    core.store
        .request_operation(created.instance.id, RequestId::new(), OperationKind::Remove)?;
    core.store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Removed,
    )?;
    Ok(())
}

#[test]
fn test_creation_retry_does_not_require_artifacts_to_still_exist() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = capsid_controller::testing::core(&root)?;
    let request_id = RequestId::new();
    let spec = InstanceSpec {
        image: capsid_store::testing::image_id('a'),
        argv: vec!["/echo".to_owned()],
        ..capsid_store::testing::spec("retry")
    };
    let original = core
        .store
        .create_instance(NewInstance::new(request_id, spec.clone()))?;
    remove(&mut core, &original)?;
    let retry = dispatch(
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
    assert_eq!(
        core.store.list_instances()?,
        [] as [capsid_model::Instance; 0]
    );
    assert!(fs::read_dir(root.attempts())?.next().is_none());
    Ok(())
}

#[test]
fn test_a_token_names_an_image_by_digest_only_after_its_project_published_it() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = capsid_controller::testing::core(&root)?;
    let spec = InstanceSpec {
        image: capsid_store::testing::image_id('a'),
        argv: vec!["/echo".to_owned()],
        ..capsid_store::testing::spec("borrowed")
    };
    let create = |spec: &InstanceSpec| Create {
        request: CreateRequest {
            worker: None,
            request_id: RequestId::new(),
            spec: spec.clone(),
        },
        transfer: None,
    };
    let unpublished = format!("image {} not found", spec.image);
    core.store
        .set_actor(Some(capsid_model::access::Principal::Token {
            id: capsid_model::TokenId::new(),
            name: "ci".into(),
        }));
    let refused = dispatch(create(&spec), &mut core).err().ok_or("created")?;
    assert_eq!(refused.category(), Category::NotFound);
    assert!(refused.to_string().contains(&unpublished), "{refused}");

    core.store.record_prepared_image(&spec.image)?;
    if let Err(error) = dispatch(create(&spec), &mut core) {
        assert!(!error.to_string().contains(&unpublished), "{error}");
    }

    // The socket owner is trusted with any digest.
    core.store
        .set_actor(Some(capsid_model::access::Principal::Root));
    let other = InstanceSpec {
        image: capsid_store::testing::image_id('b'),
        ..capsid_store::testing::spec("root")
    };
    if let Err(error) = dispatch(create(&other), &mut core) {
        assert!(!error.to_string().contains("not found"), "{error}");
    }
    Ok(())
}

#[test]
fn test_named_run_retry_does_not_require_its_alias_or_image_to_still_exist() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = capsid_controller::testing::core(&root)?;
    let request_id = RequestId::new();
    let run = RunSpec {
        name: capsid_store::testing::valid_name("named-retry"),
        auto_remove: false,
        tolerate: Default::default(),
        launch: Launch::new("alias-no-longer-present".to_owned()),
    };
    let original = core.store.create_instance(
        NewInstance::new(
            request_id,
            InstanceSpec {
                name: run.name.clone(),
                image: capsid_store::testing::image_id('b'),
                argv: vec!["/app".to_owned()],
                resources: run.launch.resources.clone(),
                ..capsid_store::testing::spec("named-retry")
            },
        )
        .run(NamedCreation {
            run: run.clone(),
            manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
        }),
    )?;
    remove(&mut core, &original)?;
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
    assert!(busy.is_err_and(|error| error.is_busy()));
    let mut changed = run.clone();
    changed.launch.image = "a different alias".to_owned();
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
    assert_eq!(
        core.store.list_instances()?,
        [] as [capsid_model::Instance; 0]
    );
    Ok(())
}

#[test]
fn test_local_authority_authenticates_the_node_and_cleans_up_stopped_dispatch() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = capsid_controller::testing::core(&root)?;
    let node = WorkerJournal::open(&root.worker_db())?.node_id()?;
    let definition: Definition = serde_json::from_value(json!({
        "kind":"policy", "spec":{
            "permissions":[{"destination":{"host":"example.com","port":443},"operation":"connect"}],
            "limits":{"concurrent":2,"requests":10,"bytes":1024,"lifetime_seconds":60,"idle_seconds":10}
        }
    }))?;
    let policy =
        core.store
            .put_egress(RequestId::new(), "agent", None, Valid::create(definition)?)?;
    let spec = InstanceSpec {
        argv: vec!["/bin/true".to_owned()],
        egress: EgressPolicy::Restricted(policy.reference),
        ..capsid_store::testing::spec("stopped-agent")
    };
    let instance = core
        .store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let now = capsid_model::time::UnixMillis::now();
    let grant = core.store.issue_egress_grant(
        Issue {
            request_id: RequestId::new(),
            scope: Scope {
                cluster: None,
                node,
                instance: instance.id,
                attempt: instance.attempt,
            },
        },
        now,
    )?;
    let handle = Handle {
        grant: grant.id,
        scope: grant.scope.clone(),
    };
    let id = RequestId::new();
    core.store.reserve_egress_operation(
        id,
        &handle,
        Target::Proxy {
            destination: Destination::authority("example.com:443", None)?,
            operation: Operation::Connect,
        },
        now,
    )?;
    core.store.reserve_egress_bytes(id, &handle, 7, now)?;
    core.store.dispatch_egress_operation(id, &handle, now)?;
    core.store
        .request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;

    let mut forged = handle.clone();
    forged.scope.node = NodeId::new();
    let close = |handle| Local {
        request: grants::Request {
            handle,
            action: Action::Close {
                id,
                outcome: Outcome::Uncertain,
            },
        },
    };
    assert!(dispatch(close(forged), &mut core).is_err());
    let response = dispatch(close(handle.clone()), &mut core)?;
    assert!(response.now_ms >= i64::try_from(now.as_ms())?);
    let details = serde_json::to_value(dispatch(InspectGrant { id: grant.id }, &mut core)?)?;
    assert_eq!(details["grant"]["scope"]["node"], node.to_string());
    assert_eq!(details["remaining"]["bytes"], 1017);
    let grant_id = grant.id.to_string();
    let current = serde_json::to_value(dispatch(
        Status {
            target: "stopped-agent".to_owned(),
        },
        &mut core,
    )?)?;
    assert_eq!(current["grant"]["id"], grant_id);
    assert_eq!(
        current["grant"]["scope"]["attempt"],
        instance.attempt.to_string()
    );
    assert_eq!(
        details["policy"]["permissions"][0]["destination"]["host"],
        "example.com"
    );
    let page = serde_json::to_value(dispatch(
        Operations {
            id: grant.id,
            filter: "uncertain".parse::<OperationFilter>()?,
            after: None,
        },
        &mut core,
    )?)?;
    assert_eq!(
        page["operations"]
            .as_array()
            .ok_or("missing operations")?
            .len(),
        1
    );
    assert_eq!(page["operations"][0]["id"], id.to_string());
    assert_eq!(
        page["operations"][0]["state"],
        json!({"kind":"closed", "outcome":"uncertain"})
    );
    assert!("unknown".parse::<OperationFilter>().is_err());
    let Reply::Reservation(reservation) = response.reply else {
        return Err("cleanup reply was not a reservation".into());
    };
    assert_eq!(reservation.bytes, 7);
    assert_eq!(
        reservation.state,
        OperationState::Closed {
            outcome: Outcome::Uncertain
        }
    );
    assert!(
        dispatch(
            Local {
                request: grants::Request {
                    handle,
                    action: Action::Check,
                },
            },
            &mut core,
        )
        .is_err()
    );
    Ok(())
}
