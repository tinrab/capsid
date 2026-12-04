use capsid_host::StateLayout;
use capsid_model::{
    InstanceSpec, ObservedState, OperationKind, PreparationId,
    checkpoint::Artifact,
    template::{self, CreateRequest, Manifest},
    versions,
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::ContentDigest;
use capsid_store::testing::valid_name;

use super::*;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

use capsid_worker::admission;

fn prepared_metadata(root: &Path, id: &ContentDigest) -> std::io::Result<()> {
    std::fs::create_dir_all(root.image(id))?;
    std::fs::write(
        root.image(id).manifest(),
        image::test_manifest(
            "unopened.ext4",
            &capsid_store::testing::image_id('0'),
            1,
            "/app",
        ),
    )?;
    Ok(())
}

// An image run that waits before creation keeps its source and can be
// cancelled; an offline target never falls back to local execution.
fn image_run_waits_before_creation(cached: bool, target: Option<NodeId>) -> Result {
    let temporary = tempfile::tempdir()?;
    let state = temporary.path().join("node");
    let root = state.as_path();
    let mut core = capsid_controller::testing::core(root)?;
    let image = capsid_store::testing::image_id('a');
    prepared_metadata(root, &image)?;
    let id = PreparationId::new();
    let prepared = serde_json::json!({
        "kind":"ready", "cache_hit":false,
        "image":{"id":image,"manifest":format!("sha256:{}", "b".repeat(64)),"assets":"fixture",
            "defaults":{"entrypoint":["/app"],"command":[],"environment":{},"working_directory":"/","user":"0:0","stop_signal":"SIGTERM"}}
    });
    let mut preparation = serde_json::json!({
        "id":id,"attempt":capsid_model::AttemptId::new(),
        "request":{"request_id":RequestId::new(),"archive":format!("sha256:{}", "c".repeat(64)),"name":"cached","reference":null},
        "state":if cached { prepared.clone() } else { serde_json::json!({"kind":"queued"}) },
        "cleanup":"resources_removed"
    });
    let catalog = rusqlite::Connection::open(root.join("images.db"))?;
    catalog.execute(
        "INSERT INTO preparations(id,cache_key,record) VALUES(?1,'fixture',?2)",
        rusqlite::params![id.to_string(), serde_json::to_string(&preparation)?],
    )?;
    catalog.execute(
        "INSERT INTO image_names(project,name,runtime,preparation) VALUES(?1,'cached','firecracker',?2)",
        rusqlite::params![capsid_model::ProjectId::DEFAULT, id.to_string()],
    )?;
    core.worker.admission_mut().auxiliary = Some(Reservations {
        memory_mib: capsid_host::host_memory()?.total_mib,
        disk_bytes: 0,
    });
    let request = RequestId::new();
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"waiting","image":"cached","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    assert!(matches!(
        start(
            root,
            &mut core.worker,
            &mut core.store,
            &core.images,
            request,
            run.clone(),
            target
        )?,
        RunResponse::Pending(_)
    ));
    preparation["state"] = prepared;
    catalog.execute(
        "UPDATE preparations SET record=?1 WHERE id=?2",
        rusqlite::params![serde_json::to_string(&preparation)?, id.to_string()],
    )?;
    poll(&mut core.context()?)?;
    let retained = core
        .store
        .get_run_intent(request)?
        .ok_or("missing waiting image run")?;
    assert_eq!(
        retained.state,
        State::Pending {
            stage: RunStage::Capacity
        }
    );
    assert_eq!(retained.source, RunSource::Preparation { preparation: id });
    assert!(core.store.list_instances()?.is_empty());
    let cancelled = RequestId::new();
    let mut other = run.clone();
    other.name = valid_name("cancelled");
    start(
        root,
        &mut core.worker,
        &mut core.store,
        &core.images,
        cancelled,
        other,
        target,
    )?;
    cancel(&mut core.store, cancelled)?;
    catalog.execute("DELETE FROM image_names", [])?;
    capsid_controller::testing::reopen_store(&mut core)?;
    assert!(matches!(
        start(
            root,
            &mut core.worker,
            &mut core.store,
            &core.images,
            request,
            run,
            target
        )?,
        RunResponse::Pending(_)
    ));
    core.worker.admission_mut().auxiliary = Some(Reservations::default());
    poll(&mut core.context()?)?;
    if target.is_some() {
        assert!(
            core.store.get_creation(request)?.is_none(),
            "offline target fell back to local execution"
        );
        let retained = core
            .store
            .get_run_intent(request)?
            .ok_or("lost selected worker")?;
        assert_eq!(retained.worker, target);
        assert_eq!(retained.source, RunSource::Preparation { preparation: id });
        assert!(core.store.get_creation(cancelled)?.is_none());
        cancel(&mut core.store, request)?;
        poll(&mut core.context()?)?;
        assert!(core.store.list_instances()?.is_empty());
        return Ok(());
    }
    let created = core
        .store
        .get_creation(request)?
        .ok_or("capacity release did not create original run")?;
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
    assert_eq!(
        core.worker
            .reservations(&core.store.list_instances()?, None)?
            .memory_mib,
        admission::reserved_memory_mib(&created.instance.spec)?
    );
    assert_eq!(std::fs::read_dir(root.attempts())?.count(), 0);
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
fn test_cached_image_run_for_an_offline_target_stays_pending() -> Result {
    image_run_waits_before_creation(true, Some(NodeId::new()))
}

#[test]
fn test_queued_image_run_for_an_offline_target_stays_pending() -> Result {
    image_run_waits_before_creation(false, Some(NodeId::new()))
}

#[test]
fn test_template_capacity_wait_survives_restart_without_allocating_attempts() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let mut core = capsid_controller::testing::core(&root)?;
    let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"source", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/sh"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    prepared_metadata(&root, &spec.image)?;
    let source = core
        .store
        .create_instance(NewInstance::new(RequestId::new(), spec.clone()))?
        .instance;
    core.store
        .request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
    core.store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let captured = core.store.create_template(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "source".into(),
            name: Some("python".into()),
        },
        128 * 1024 * 1024,
    )?;
    let mut ready = captured.clone();
    ready.state = template::State::Ready;
    let artifact = Artifact {
        size_bytes: 1,
        digest: capsid_store::testing::image_id('b'),
    };
    ready.manifest = Some(Manifest {
        version: versions::STATE_RECORD,
        id: captured.id,
        image: spec.image.clone(),
        private_disk: artifact.clone(),
        kernel: artifact.clone(),
        runtime: artifact.clone(),
        application: artifact,
    });
    core.store.observe_template(&captured, &ready)?;
    let request = RequestId::new();
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"clone", "template":"python",
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    spec.name = valid_name("clone");
    core.store.begin_run(
        request,
        run.clone(),
        RunSource::Template {
            template: captured.id,
            manifest: ContentDigest::read(b"manifest".as_slice())?,
            spec: Box::new(spec),
        },
    )?;
    // Charge all host RAM to another accepted owner. No large VM is started.
    core.worker.admission_mut().auxiliary = Some(Reservations {
        memory_mib: capsid_host::host_memory()?.total_mib,
        disk_bytes: 0,
    });
    poll(&mut core.context()?)?;
    capsid_controller::testing::reopen_store(&mut core)?;
    poll(&mut core.context()?)?;
    let intent = core
        .store
        .get_run_intent(request)?
        .ok_or("missing pending clone")?;
    assert!(matches!(
        intent.state,
        State::Pending {
            stage: RunStage::Capacity
        }
    ));
    assert!(
        matches!(intent.source, RunSource::Template { template, .. } if template == captured.id)
    );
    assert!(core.store.get_creation(request)?.is_none());
    assert_eq!(core.store.list_instances()?.len(), 1);
    assert_eq!(std::fs::read_dir(root.attempts())?.count(), 0);
    let mut conflicting = run;
    conflicting.name = valid_name("other");
    assert!(matches!(
        start(
            &root,
            &mut core.worker,
            &mut core.store,
            &core.images,
            request,
            conflicting,
            None
        ),
        Err(Error::Store(StoreError::Conflict(_)))
    ));
    Ok(())
}
