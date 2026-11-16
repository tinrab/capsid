use super::*;
use crate::{domain::NamedCreation, host::StateLayout, workload::Spec};

fn definition() -> Result<Spec, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"name":"web","kind":"service","image":"mutable","egress":"none"}),
    )
}

fn ready(revision: &Revision) -> Result<AcquisitionState, Box<dyn std::error::Error>> {
    Ok(AcquisitionState::Ready {
        template: None,
        manifest: cell_protocol::ContentDigest::read(b"pinned manifest".as_slice())?,
        resolved: Box::new(serde_json::from_value(
            serde_json::json!({"name":revision.spec.run(revision.id).name,"image":"a".repeat(64),"argv":["/bin/true"],"environment":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
        )?),
    })
}

#[test]
fn test_ready_selection_survives_no_replicas_reopen_and_replay_then_releases_its_cache_root()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let receipt = RequestId::new();
    let mut workload = store.deploy_workload(receipt, definition()?)?;
    let revision = store.workload_revision(workload.revision)?;
    let source = store.request_revision_source(revision.id)?;
    assert_ne!(source.request_id, workload.replicas[0].run_request);
    let pin = ready(&revision)?;
    store.observe_revision_source(&source, pin.clone())?;
    // No VM was ever needed to select and retain this image.
    workload.replicas.clear();
    workload.desired_replicas = 0;
    let tx = store.connection.transaction()?;
    workloads::save(&tx, &workload)?;
    tx.commit()?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    let selected = store.request_revision_source(revision.id)?;
    assert_eq!(selected.request_id, source.request_id);
    assert_eq!(selected.state, pin);
    assert!(store.workload_images()?.contains(&"a".repeat(64)));
    assert_eq!(store.deploy_workload(receipt, definition()?)?, workload);
    store.observe_revision_source(&selected, AcquisitionState::Queued)?;
    assert_eq!(store.revision_source(revision.id)?, selected);
    store.remove_workload("web", RequestId::new())?;
    store.finish_workload_removal(workload.id)?;
    assert!(store.workload_images()?.is_empty());
    assert_eq!(store.revision_source(revision.id)?, selected);
    Ok(())
}

#[test]
fn test_deletion_fences_creation_and_late_source_progress_in_the_acceptance_transaction()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let workload = store.deploy_workload(RequestId::new(), definition()?)?;
    let revision = store.workload_revision(workload.revision)?;
    let source = store.request_revision_source(revision.id)?;
    store.remove_workload("web", RequestId::new())?;
    let pin = ready(&revision)?;
    store.observe_revision_source(&source, pin.clone())?;
    assert_eq!(store.revision_source(revision.id)?, source);
    let AcquisitionState::Ready {
        manifest, resolved, ..
    } = pin
    else {
        unreachable!()
    };
    assert!(matches!(
        store.create_run(
            workload.replicas[0].run_request,
            NamedCreation {
                run: revision.spec.run(revision.id),
                manifest
            },
            *resolved
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.creation(workload.replicas[0].run_request)?.is_none());
    Ok(())
}

#[test]
fn test_pending_source_limit_preserves_existing_progress_and_rejected_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let workload = store.deploy_workload(RequestId::new(), definition()?)?;
    let revision = store.workload_revision(workload.revision)?;
    let first = store.request_revision_source(revision.id)?;
    for _ in 1..128 {
        let extra = Revision {
            id: RevisionId::new(),
            ..revision.clone()
        };
        store.connection.execute_unreplicated(
            "INSERT INTO workload_revisions(id,workload,record) VALUES(?1,?2,?3)",
            params![
                extra.id.to_string(),
                extra.workload.to_string(),
                serde_json::to_string(&extra)?
            ],
        )?;
        let tx = store.connection.transaction()?;
        insert(&tx, extra.id)?;
        tx.commit()?;
        store.request_revision_source(extra.id)?;
    }
    let extra = Revision {
        id: RevisionId::new(),
        ..revision
    };
    store.connection.execute_unreplicated(
        "INSERT INTO workload_revisions(id,workload,record) VALUES(?1,?2,?3)",
        params![
            extra.id.to_string(),
            extra.workload.to_string(),
            serde_json::to_string(&extra)?
        ],
    )?;
    let tx = store.connection.transaction()?;
    insert(&tx, extra.id)?;
    tx.commit()?;
    let deferred = store.revision_source(extra.id)?;
    assert!(matches!(
        store.request_revision_source(extra.id),
        Err(StoreError::Busy(_))
    ));
    assert_eq!(store.revision_source(extra.id)?, deferred);
    assert_eq!(store.request_revision_source(first.revision)?, first);
    store.observe_revision_source(
        &first,
        AcquisitionState::Failed {
            reason: "known acquisition failure".into(),
        },
    )?;
    assert_eq!(
        store.request_revision_source(extra.id)?.request_id,
        deferred.request_id
    );
    assert_eq!(
        store.revision_source(extra.id)?.state,
        AcquisitionState::Queued
    );
    assert!(matches!(
        store.request_revision_source(first.revision)?.state,
        AcquisitionState::Failed { .. }
    ));
    Ok(())
}
