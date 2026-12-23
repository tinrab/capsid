use std::{fs, io};

use capsid_artifact::testing::manifest;
use capsid_cluster_registry::testing::online_worker;
use capsid_controller::testing;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_image_catalog::ImageCatalog;
use capsid_model::{InstanceSpec, NodeId, PreparationId, ProjectId, Runtime, time::UnixMillis};
use capsid_protocol::ContentDigest;
use capsid_store::testing::{candidate, image_id, node, valid_name};

use super::*;

fn prepared_metadata(root: &StateRoot, id: &ContentDigest) -> io::Result<()> {
    fs::create_dir_all(root.image(id))?;
    fs::write(
        root.image(id).manifest(),
        manifest("unopened.ext4", &image_id('0'), 1, "/app")?,
    )?;
    Ok(())
}

// An image run that waits before creation keeps its source and can be
// cancelled; one for an offline worker never goes to another worker.
fn image_run_waits_before_creation(cached: bool, target: Option<NodeId>) -> Result {
    let temporary = tempfile::tempdir()?;
    let state = temporary.path().join("node");
    let root = &StateRoot::new(state.as_path());
    let mut core = testing::core(root)?;
    let image = image_id('a');
    prepared_metadata(root, &image)?;
    let id = PreparationId::new();
    let prepared = serde_json::json!({
        "kind":"ready", "cache_hit":false,
        "image":{"id":image,"manifest":format!("sha256:{}", "b".repeat(64)),"assets":"fixture","stored_mib":1,
            "defaults":{"entrypoint":["/app"],"command":[],"environment":{},"working_directory":"/","user":"0:0","stop_signal":"SIGTERM"}}
    });
    let mut preparation = serde_json::json!({
        "id":id,"attempt":capsid_model::AttemptId::new(),"project":ProjectId::DEFAULT,
        "request":{"request_id":RequestId::new(),"archive":format!("sha256:{}", "c".repeat(64)),"name":"cached","reference":null},
        "state":if cached { prepared.clone() } else { serde_json::json!({"kind":"queued"}) },
        "cleanup":"resources_removed","availability":"available"
    });
    let mut catalog = ImageCatalog::open(root)?;
    let transaction = catalog.transaction()?;
    let cache_key = ContentDigest::read(b"fixture".as_slice())?;
    transaction.insert_preparation(id, &cache_key, &preparation)?;
    transaction.put_name(ProjectId::DEFAULT, "cached", Runtime::Firecracker, id)?;
    transaction.commit()?;
    let request = RequestId::new();
    let mut run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"waiting","image":"cached","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    run.launch.placement.node = target;
    assert!(matches!(
        start(&mut core.context()?, request, run.clone())?,
        RunResponse::Pending(_)
    ));
    preparation["state"] = prepared;
    catalog.update_preparation(id, &preparation)?;
    poll(&mut core.context()?, true)?;
    let retained = core
        .store
        .get_run_intent(request)?
        .ok_or("missing waiting image run")?;
    assert!(matches!(
        retained.state,
        State::Pending {
            stage: RunStage::Capacity,
            blocked: Some(_),
        }
    ));
    assert_eq!(retained.source, RunSource::Preparation { preparation: id });
    assert_eq!(
        core.store.list_instances()?,
        [] as [capsid_model::Instance; 0]
    );
    let cancelled = RequestId::new();
    let mut other = run.clone();
    other.name = valid_name("cancelled");
    start(&mut core.context()?, cancelled, other)?;
    cancel(&mut core.store, cancelled, UnixMillis::now())?;
    let transaction = catalog.transaction()?;
    transaction.delete_names(id)?;
    transaction.commit()?;
    testing::reopen_store(&mut core)?;
    assert!(matches!(
        start(&mut core.context()?, request, run)?,
        RunResponse::Pending(_)
    ));
    online_worker(root, &core.store, candidate(node()).report)?;
    poll(&mut core.context()?, true)?;
    if target.is_some() {
        assert!(
            core.store.get_creation(request)?.is_none(),
            "a run for an offline worker went to another one"
        );
        let retained = core
            .store
            .get_run_intent(request)?
            .ok_or("lost selected worker")?;
        assert_eq!(retained.run.launch.placement.node, target);
        assert_eq!(retained.source, RunSource::Preparation { preparation: id });
        assert!(core.store.get_creation(cancelled)?.is_none());
        cancel(&mut core.store, request, UnixMillis::now())?;
        poll(&mut core.context()?, true)?;
        assert_eq!(
            core.store.list_instances()?,
            [] as [capsid_model::Instance; 0]
        );
        return Ok(());
    }
    let created = core
        .store
        .get_creation(request)?
        .ok_or("an online worker did not get the waiting run")?;
    assert_eq!(created.instance.spec.image, image);
    assert_eq!(core.store.list_instances()?.len(), 1);
    assert!(core.store.get_creation(cancelled)?.is_none());
    assert_eq!(
        core.store
            .get_run_intent(cancelled)?
            .ok_or("lost cancellation")?
            .state,
        State::Cancelled
    );
    assert_eq!(created.instance.worker, node());
    assert!(!root.attempts().exists());
    Ok(())
}

#[test]
fn test_cached_image_run_waits_for_capacity_before_creation() -> Result {
    image_run_waits_before_creation(true, None)
}

#[test]
fn test_queued_image_run_waits_for_preparation_and_capacity_before_creation() -> Result {
    image_run_waits_before_creation(false, None)
}

#[test]
fn test_cached_image_run_for_an_offline_worker_stays_pending() -> Result {
    image_run_waits_before_creation(true, Some(NodeId::new()))
}

#[test]
fn test_queued_image_run_for_an_offline_worker_stays_pending() -> Result {
    image_run_waits_before_creation(false, Some(NodeId::new()))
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
    prepared_metadata(&root, &spec.image)?;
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
            manifest: ContentDigest::read(b"manifest".as_slice())?,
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
