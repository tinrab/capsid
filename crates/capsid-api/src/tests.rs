use capsid_controller::{Core, Request, execute, testing};
use capsid_core::{Category, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, ObservedState, OperationKind, ProjectId, RequestId,
    access::{self, MEMBER, Role},
    api::{CreateRequest, Creation},
    edge::PutRouteRequest,
    image::version::Origin,
    time::UnixMillis,
};
use capsid_store::{
    Scope, VersionRequest,
    testing::{image, image_id, new_instance, project as new_project, running_instance, spec},
};
use serde_json::json;

use crate::{
    control::{edge::Put, instances::Create},
    testing::caller,
};

pub(crate) fn dispatch<R: Request>(request: R, core: &mut Core) -> Result<R::Reply, Error> {
    execute(request, core.context()?)
}

fn remove(core: &mut Core, created: &Creation) -> Result<(), Error> {
    core.store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    core.store.request_operation(
        created.instance.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    core.store.observe_instance(
        created.instance.id,
        created.instance.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_creation_retry_does_not_require_artifacts_to_still_exist() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = testing::core(&root)?;
    let request_id = RequestId::new();
    let spec = InstanceSpec {
        image: image_id('a'),
        argv: vec!["/echo".to_owned()],
        ..spec("retry")
    };
    let original = core
        .store
        .create_instance(new_instance(request_id, spec.clone()))?;
    remove(&mut core, &original)?;
    let retry = dispatch(
        Create {
            request: CreateRequest {
                request_id,
                spec: spec.clone(),
            },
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
                    request_id: RequestId::new(),
                    spec,
                },
            },
            &mut core,
        )
        .is_err()
    );
    assert_eq!(
        core.store.list_instances()?,
        [] as [capsid_model::Instance; 0]
    );
    assert!(!root.attempts().exists());
    Ok(())
}

#[test]
fn test_a_token_names_an_image_by_digest_only_when_its_project_sees_a_name_for_it() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = testing::core(&root)?;
    let borrowed = InstanceSpec {
        image: image_id('a'),
        argv: vec!["/echo".to_owned()],
        ..spec("borrowed")
    };
    let create = |spec: &InstanceSpec| Create {
        request: CreateRequest {
            request_id: RequestId::new(),
            spec: spec.clone(),
        },
    };
    let other = new_project(&mut core.store, "other")?;
    core.store.in_scope(Scope::Project(other), |store| {
        store.add_image_version(
            RequestId::new(),
            "app",
            VersionRequest::Build,
            &image('a', '0'),
            Origin::Import,
            UnixMillis::now(),
        )
    })?;
    core.store.set_actor(Some(access::Principal::Token {
        id: capsid_model::TokenId::new(),
        name: "ci".into(),
    }));
    let refused = dispatch(create(&borrowed), &mut core)
        .err()
        .ok_or("created")?;
    assert_eq!(refused.category(), Category::NotFound);
    assert!(refused.to_string().contains("image not found"), "{refused}");

    core.store.set_actor(Some(access::Principal::Root));
    if let Err(error) = dispatch(create(&borrowed), &mut core) {
        assert!(!error.to_string().contains("not found"), "{error}");
    }
    Ok(())
}

#[test]
fn test_only_who_may_run_commands_in_a_sandbox_makes_a_route_to_it() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = testing::core(&root)?;
    let project = ProjectId::DEFAULT;
    let router = Role {
        name: "router".parse()?,
        owner: None,
        actions: vec!["route.*".parse()?, "instance.read".parse()?],
        built_in: false,
    };
    core.store.put_role(None, &router)?;
    let router = caller(&mut core.store, "router", project, "router")?;
    let member = caller(&mut core.store, "member", project, MEMBER)?;
    let sandbox = new_instance(RequestId::new(), spec("box"));
    running_instance(&mut core.store, sandbox)?;
    for target in [
        json!({"kind": "sandbox", "sandbox": "box", "port": 3000}),
        json!({"kind": "sandbox", "sandbox": "later", "port": 3000}),
        json!({"kind": "screens"}),
    ] {
        for (caller, allowed) in [(&router, false), (&member, true)] {
            let put = Put {
                caller: caller.clone(),
                name: "preview".parse()?,
                request: PutRouteRequest {
                    spec: serde_json::from_value(json!({"target": target}))?,
                },
            };
            let refused = dispatch(put, &mut core).err();
            assert_eq!(
                refused.map(|error| error.category()),
                (!allowed).then_some(Category::PermissionDenied),
                "{target}"
            );
        }
    }
    Ok(())
}
