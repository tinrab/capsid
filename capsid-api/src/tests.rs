use capsid_controller::{Core, Request, execute, testing};
use capsid_core::{Category, testing::Result};
use capsid_error::Error;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, ObservedState, OperationKind, RequestId, access,
    api::{CreateRequest, Creation},
    time::UnixMillis,
};
use capsid_store::testing::{image_id, new_instance, spec};

use crate::control::instances::Create;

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
    let unnamed = format!("image {} not found", borrowed.image);
    core.store.set_actor(Some(access::Principal::Token {
        id: capsid_model::TokenId::new(),
        name: "ci".into(),
    }));
    let refused = dispatch(create(&borrowed), &mut core)
        .err()
        .ok_or("created")?;
    assert_eq!(refused.category(), Category::NotFound);
    assert!(refused.to_string().contains(&unnamed), "{refused}");

    // The socket owner is trusted with any digest.
    core.store.set_actor(Some(access::Principal::Root));
    let other = InstanceSpec {
        image: image_id('b'),
        ..spec("root")
    };
    if let Err(error) = dispatch(create(&other), &mut core) {
        assert!(!error.to_string().contains("not found"), "{error}");
    }
    Ok(())
}
