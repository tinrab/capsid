use crate::testing::new_instance;
use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{NamedCreation, Valid, time::UnixMillis, workload::Spec};

use crate::{controller::workload_sources::*, testing};

fn definition() -> Result<Spec, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"name":"web","kind":"service","image":"mutable","egress":"none"}),
    )
}

fn ready(revision: &Revision) -> Result<AcquisitionState> {
    Ok(AcquisitionState::Ready {
        manifest: capsid_protocol::ContentDigest::read(b"pinned manifest".as_slice())?,
        resolved: Box::new(testing::small_spec(revision.spec.run(revision.id).name)),
    })
}

#[test]
fn test_ready_selection_survives_no_replicas_reopen_and_replay_then_releases_its_cache_root()
-> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let receipt = RequestId::new();
    let mut workload =
        store.deploy_workload(receipt, Valid::create(definition()?)?, UnixMillis::now())?;
    let revision = store.find_workload_revision(workload.revision)?;
    let source = store.request_revision_source(revision.id)?;
    assert_ne!(source.request_id, workload.replicas[0].run_request);
    let pin = ready(&revision)?;
    store.observe_revision_source(&source, pin.clone())?;
    // No VM was ever needed to select and retain this image.
    workload.replicas.clear();
    workload.desired_replicas = 0;
    let tx = store.connection.write()?;
    workloads::update_workload(&tx, &workload, UnixMillis::now())?;
    tx.commit()?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let selected = store.request_revision_source(revision.id)?;
    assert_eq!(selected.request_id, source.request_id);
    assert_eq!(selected.state, pin);
    assert!(
        store
            .list_workload_images()?
            .contains(&testing::image_id('a'))
    );
    assert_eq!(
        store.deploy_workload(receipt, Valid::create(definition()?)?, UnixMillis::now())?,
        workload
    );
    store.observe_revision_source(&selected, AcquisitionState::Queued)?;
    assert_eq!(store.find_revision_source(revision.id)?, selected);
    store.remove_workload(
        "web",
        RequestId::new(),
        false,
        UnixMillis::now(),
        &testing::boot(),
    )?;
    store.finish_workload_removal(workload.id, UnixMillis::now())?;
    assert_eq!(store.list_workload_images()?, []);
    assert_eq!(store.find_revision_source(revision.id)?, selected);
    Ok(())
}

#[test]
fn test_deletion_fences_creation_and_late_source_progress_in_the_acceptance_transaction() -> Result
{
    let mut store = testing::store()?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition()?)?,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(workload.revision)?;
    let source = store.request_revision_source(revision.id)?;
    store.remove_workload(
        "web",
        RequestId::new(),
        false,
        UnixMillis::now(),
        &testing::boot(),
    )?;
    let pin = ready(&revision)?;
    store.observe_revision_source(&source, pin.clone())?;
    assert_eq!(store.find_revision_source(revision.id)?, source);
    let AcquisitionState::Ready {
        manifest, resolved, ..
    } = pin
    else {
        unreachable!()
    };
    assert!(matches!(
        store.create_instance(
            new_instance(workload.replicas[0].run_request, *resolved).run(NamedCreation {
                run: revision.spec.run(revision.id),
                manifest
            })
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(
        store
            .get_creation(workload.replicas[0].run_request)?
            .is_none()
    );
    Ok(())
}

#[test]
fn test_pending_source_limit_preserves_existing_progress_and_rejected_identity() -> Result {
    let mut store = testing::store()?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition()?)?,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(workload.revision)?;
    let first = store.request_revision_source(revision.id)?;
    for number in 1..128 {
        let extra = Revision {
            id: RevisionId::new(),
            ..revision.clone()
        };
        store.connection.execute_unreplicated(
            "INSERT INTO workload_revisions (id, workload, number, record) VALUES (?1, ?2, ?3, ?4)",
            params![
                extra.id,
                extra.workload,
                number + 1,
                serde_json::to_string(&extra)?
            ],
        )?;
        let tx = store.connection.write()?;
        insert(&tx, extra.id)?;
        tx.commit()?;
        store.request_revision_source(extra.id)?;
    }
    let extra = Revision {
        id: RevisionId::new(),
        ..revision
    };
    store.connection.execute_unreplicated(
        "INSERT INTO workload_revisions (id, workload, number, record) VALUES (?1, ?2, 129, ?3)",
        params![extra.id, extra.workload, serde_json::to_string(&extra)?],
    )?;
    let tx = store.connection.write()?;
    insert(&tx, extra.id)?;
    tx.commit()?;
    let deferred = store.find_revision_source(extra.id)?;
    assert!(matches!(
        store.request_revision_source(extra.id),
        Err(ref error) if error.is_busy()
    ));
    assert_eq!(store.find_revision_source(extra.id)?, deferred);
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
        store.find_revision_source(extra.id)?.state,
        AcquisitionState::Queued
    );
    assert!(matches!(
        store.request_revision_source(first.revision)?.state,
        AcquisitionState::Failed { .. }
    ));
    Ok(())
}
