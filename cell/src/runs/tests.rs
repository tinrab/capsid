use cell_model::{
    InstanceSpec, ObservedState, OperationKind, RuntimeMode,
    checkpoint::Artifact,
    template::{self, CreateRequest, Manifest},
};
use cell_protocol::ContentDigest;

use super::*;
use crate::{
    host::StateLayout,
    testing::{Result, valid_name},
    versions,
    worker::admission::Reservations,
};

fn prepared_metadata(root: &Path, id: &ContentDigest) -> std::io::Result<()> {
    std::fs::create_dir_all(root.image(id))?;
    std::fs::write(
        root.image(id).manifest(),
        image::test_manifest("unopened.ext4", &crate::testing::image_id('0'), 1, "/app"),
    )?;
    Ok(())
}

#[test]
fn test_image_runs_wait_before_creation_keep_their_source_and_allow_cancellation() -> Result {
    for (cached, target) in [
        (true, None),
        (false, None),
        (true, Some(NodeId::new())),
        (false, Some(NodeId::new())),
    ] {
        let temporary = tempfile::tempdir()?;
        let state = temporary.path().join("node");
        let root = state.as_path();
        let drivers = crate::testing::drivers();
        let mut worker = crate::testing::worker(root)?;
        let images = preparation::Controller::open(
            root.to_owned(),
            None,
            RuntimeMode::DiagnosticUnjailed,
            drivers,
            Default::default(),
        )?;
        let mut pulls = pull::Controller::open(root, Default::default())?;
        let mut store = ControllerStore::open(&root.controller_db())?;
        ArtifactCache::configure(root, None)?;
        let image = crate::testing::image_id('a');
        prepared_metadata(root, &image)?;
        let id = PreparationId::new();
        let prepared = serde_json::json!({
            "kind":"ready", "cache_hit":false,
            "image":{"id":image,"manifest":format!("sha256:{}", "b".repeat(64)),"assets":"fixture",
                "defaults":{"entrypoint":["/app"],"command":[],"environment":{},"working_directory":"/","user":"0:0","stop_signal":"SIGTERM"}}
        });
        let mut preparation = serde_json::json!({
            "id":id,"attempt":cell_model::AttemptId::new(),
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
            "INSERT INTO image_names(name,runtime,preparation) VALUES('cached','firecracker',?1)",
            [id.to_string()],
        )?;
        worker.admission_mut().auxiliary = Some(Reservations {
            memory_mib: crate::worker::admission::host_memory()?.total_mib,
            disk_bytes: 0,
        });
        let request = RequestId::new();
        let run: RunSpec = serde_json::from_value(serde_json::json!({
            "name":"waiting","image":"cached","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
        }))?;
        assert!(matches!(
            start(
                root,
                &mut worker,
                &mut store,
                &images,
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
        poll(
            &mut Context::create(root, &mut store, &mut worker)?,
            &images,
            &mut pulls,
        )?;
        let retained = store
            .get_run_intent(request)?
            .ok_or("missing waiting image run")?;
        assert_eq!(
            retained.state,
            State::Pending {
                stage: RunStage::Capacity
            }
        );
        assert_eq!(retained.source, RunSource::Preparation { preparation: id });
        assert!(store.list_instances()?.is_empty());
        let cancelled = RequestId::new();
        let mut other = run.clone();
        other.name = valid_name("cancelled");
        start(
            root,
            &mut worker,
            &mut store,
            &images,
            cancelled,
            other,
            target,
        )?;
        cancel(&mut store, cancelled)?;
        catalog.execute("DELETE FROM image_names", [])?;
        drop(store);
        let mut store = ControllerStore::open(&root.controller_db())?;
        assert!(matches!(
            start(root, &mut worker, &mut store, &images, request, run, target)?,
            RunResponse::Pending(_)
        ));
        worker.admission_mut().auxiliary = Some(Reservations::default());
        poll(
            &mut Context::create(root, &mut store, &mut worker)?,
            &images,
            &mut pulls,
        )?;
        if target.is_some() {
            assert!(
                store.get_creation(request)?.is_none(),
                "offline target fell back to local execution"
            );
            let retained = store
                .get_run_intent(request)?
                .ok_or("lost selected worker")?;
            assert_eq!(retained.worker, target);
            assert_eq!(retained.source, RunSource::Preparation { preparation: id });
            assert!(store.get_creation(cancelled)?.is_none());
            cancel(&mut store, request)?;
            poll(
                &mut Context::create(root, &mut store, &mut worker)?,
                &images,
                &mut pulls,
            )?;
            assert!(store.list_instances()?.is_empty());
            continue;
        }
        let created = store
            .get_creation(request)?
            .ok_or("capacity release did not create original run")?;
        assert_eq!(created.instance.spec.image, image);
        assert_eq!(store.list_instances()?.len(), 1);
        assert!(store.get_creation(cancelled)?.is_none());
        assert_eq!(
            store
                .get_run_intent(cancelled)?
                .ok_or("lost cancellation")?
                .state,
            State::Cancelled
        );
        assert_eq!(
            worker
                .reservations(&store.list_instances()?, None)?
                .memory_mib,
            crate::worker::admission::reserved_memory_mib(&created.instance.spec)?
        );
        assert_eq!(std::fs::read_dir(root.attempts())?.count(), 0);
    }
    Ok(())
}

#[test]
fn test_template_capacity_wait_survives_restart_without_allocating_attempts() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("node");
    let drivers = crate::testing::drivers();
    let mut worker = crate::testing::worker(root.as_path())?;
    let images = preparation::Controller::open(
        root.as_path().to_owned(),
        None,
        RuntimeMode::DiagnosticUnjailed,
        drivers,
        Default::default(),
    )?;
    let mut pulls = pull::Controller::open(root.as_path(), Default::default())?;
    let path = root.as_path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let mut spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"source", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/sh"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    prepared_metadata(root.as_path(), &spec.image)?;
    let source = store
        .create_instance(NewInstance::new(RequestId::new(), spec.clone()))?
        .instance;
    store.request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let captured = store.create_template(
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
        digest: crate::testing::image_id('b'),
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
    store.observe_template(&captured, &ready)?;
    let request = RequestId::new();
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"clone", "template":"python",
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    spec.name = valid_name("clone");
    store.begin_run(
        request,
        run.clone(),
        RunSource::Template {
            template: captured.id,
            manifest: cell_protocol::ContentDigest::read(b"manifest".as_slice())?,
            spec: Box::new(spec),
        },
    )?;
    // Charge all host RAM to another accepted owner. No large VM is started.
    worker.admission_mut().auxiliary = Some(Reservations {
        memory_mib: crate::worker::admission::host_memory()?.total_mib,
        disk_bytes: 0,
    });
    poll(
        &mut Context::create(root.as_path(), &mut store, &mut worker)?,
        &images,
        &mut pulls,
    )?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    poll(
        &mut Context::create(root.as_path(), &mut store, &mut worker)?,
        &images,
        &mut pulls,
    )?;
    let intent = store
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
    assert!(store.get_creation(request)?.is_none());
    assert_eq!(store.list_instances()?.len(), 1);
    assert_eq!(std::fs::read_dir(root.as_path().attempts())?.count(), 0);
    let mut conflicting = run;
    conflicting.name = valid_name("other");
    assert!(matches!(
        start(
            root.as_path(),
            &mut worker,
            &mut store,
            &images,
            request,
            conflicting,
            None
        ),
        Err(Error::Store(StoreError::Conflict(_)))
    ));
    Ok(())
}
