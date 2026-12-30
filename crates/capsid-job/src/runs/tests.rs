use capsid_cluster_registry::testing::online_worker;
use capsid_controller::testing;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, NodeId, RegistryReference,
    image::{request::Source, version::Origin},
    testing::{image, image_id},
    time::UnixMillis,
};
use capsid_store::{
    VersionRequest,
    testing::{candidate, node, valid_name},
};

use super::*;

const IMAGE: &str = "registry.example/app:1";

fn capacity_wait(state: &State) -> bool {
    matches!(
        state,
        State::Pending {
            stage: RunStage::Capacity,
            blocked: Some(_),
        }
    )
}

#[test]
fn test_run_whose_image_was_pulled_first_goes_only_to_its_worker() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = testing::core(&root)?;
    let mut run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"waiting", "image":IMAGE, "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let offline = NodeId::new();
    run.launch.placement.node = Some(offline);
    let request = RequestId::new();
    assert!(matches!(
        start(&mut core.context()?, request, run.clone())?,
        RunResponse::Pending(_)
    ));
    poll(&mut core.context()?, true)?;
    let waiting = core.store.get_run_intent(request)?.ok_or("no run")?;
    let RunSource::Awaited { request: pull } = waiting.source else {
        return Err("the run doesn't wait for its image".into());
    };
    let reference: RegistryReference = IMAGE.parse()?;
    let asked = VersionRequest::Fetch {
        source: Source::Registry {
            reference: reference.clone(),
        },
    };
    let origin = Origin::Pull {
        reference,
        digest: image_id('a'),
    };
    let stored = image('a', '0');
    core.store
        .add_image_version(pull, IMAGE, asked, &stored, origin, UnixMillis::now())?;
    online_worker(&root, &core.store, candidate(node()).report)?;
    poll(&mut core.context()?, true)?;
    let resolved = core.store.get_run_intent(request)?.ok_or("no run")?;
    assert!(capacity_wait(&resolved.state), "{:?}", resolved.state);
    let RunSource::Resolved { spec } = resolved.source else {
        return Err("the run didn't take its image".into());
    };
    assert_eq!(spec.image, *stored.id());
    assert!(core.store.get_creation(request)?.is_none());

    cancel(&mut core.store, request, UnixMillis::now())?;
    let request = RequestId::new();
    run.launch.placement.node = None;
    start(&mut core.context()?, request, run)?;
    poll(&mut core.context()?, true)?;
    let created = core
        .store
        .get_creation(request)?
        .ok_or("an online worker did not get the run")?;
    assert_eq!(created.instance.worker, node());
    assert_eq!(core.store.list_instances()?.len(), 1);
    Ok(())
}

#[test]
fn test_resolved_capacity_wait_survives_restart_without_allocating_attempts() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("node"));
    let mut core = testing::core(&root)?;
    let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"member", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/sh"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let request = RequestId::new();
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"member", "image":"python",
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    spec.name = valid_name("member");
    core.store.begin_run(
        request,
        run.clone(),
        RunSource::Resolved {
            spec: Box::new(spec),
        },
        UnixMillis::now(),
    )?;
    // No worker is online.
    poll(&mut core.context()?, true)?;
    testing::reopen_store(&mut core)?;
    poll(&mut core.context()?, true)?;
    let intent = core
        .store
        .get_run_intent(request)?
        .ok_or("missing pending run")?;
    assert!(matches!(
        intent.state,
        State::Pending {
            stage: RunStage::Capacity,
            ..
        }
    ));
    assert!(matches!(intent.source, RunSource::Resolved { .. }));
    assert!(core.store.get_creation(request)?.is_none());
    assert_eq!(
        core.store.list_instances()?,
        [] as [capsid_model::Instance; 0]
    );
    assert!(!root.attempts().exists());
    let mut conflicting = run;
    conflicting.name = valid_name("other");
    assert!(matches!(
        start(&mut core.context()?, request, conflicting),
        Err(Error::Store(ref error)) if error.category() == Category::Conflict
    ));
    Ok(())
}
