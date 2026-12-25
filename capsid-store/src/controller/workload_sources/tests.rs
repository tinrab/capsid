use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{Valid, time::UnixMillis, workload::Spec};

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
    store.remove_workload("web", RequestId::new(), false, UnixMillis::now())?;
    store.finish_workload_removal(workload.id, UnixMillis::now())?;
    assert_eq!(store.list_workload_images()?, []);
    assert_eq!(store.find_revision_source(revision.id)?, selected);
    Ok(())
}
