use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{Valid, time::UnixMillis, workload::Spec};

use crate::{
    ControllerStore,
    controller::workloads::{self, scaling::*},
};

fn spec(count: u16) -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name":"web","kind":"service","image":"mutable","egress":"none","replicas":count
    }))?)
}

#[test]
fn test_count_only_changes_keep_template_and_receipts_never_reapply_historical_intent() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let deploy = RequestId::new();
    let first = store.deploy_workload(deploy, Valid::create(spec(1)?)?, UnixMillis::now())?;
    let request = RequestId::new();
    let three = store.scale_workload("web", request, 3, UnixMillis::now())?;
    assert_eq!(three.replicas[0], first.replicas[0]);
    assert_eq!(three.revision, first.revision);
    assert_eq!(three.template_generation, first.template_generation);
    assert_eq!(three.generation, first.generation + 1);
    assert!(
        three
            .replicas
            .iter()
            .all(|replica| replica.rollout.is_none())
    );
    assert_eq!(store.list_workload_revisions("web")?.len(), 1);
    let zero = store.scale_workload("web", RequestId::new(), 0, UnixMillis::now())?;
    assert!(zero.replicas.iter().all(|replica| matches!(
        replica.state,
        State::Retiring {
            phase: RetirementPhase::Withdrawing,
            ..
        }
    )));
    for replica in &zero.replicas {
        assert!(!workloads::launch_allowed(
            &store.connection,
            replica.run_request
        )?);
    }
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.scale_workload("web", request, 3, UnixMillis::now())?,
        zero
    );
    assert_eq!(
        store.deploy_workload(deploy, Valid::create(spec(1)?)?, UnixMillis::now())?,
        zero
    );
    assert_eq!(
        store.get_workload_selection(request)?,
        Some(desired(&three))
    );
    let two = store.scale_workload("web", RequestId::new(), 2, UnixMillis::now())?;
    let fresh = two
        .replicas
        .iter()
        .filter(|replica| replica.state == State::Pending)
        .collect::<Vec<_>>();
    assert_eq!(fresh.len(), 2);
    assert!(fresh.iter().all(|replica| {
        zero.replicas
            .iter()
            .all(|old| old.id != replica.id && old.run_request != replica.run_request)
    }));
    Ok(())
}
