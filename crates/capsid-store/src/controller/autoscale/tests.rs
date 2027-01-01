use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{Valid, time::UnixMillis, workload::Spec};

use crate::controller::autoscale::*;

fn spec() -> Result<Spec, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","published_ports":["8080:80"],"autoscale":{}}),
    )
}

fn scale(
    store: &mut ControllerStore,
    read: &Workload,
    control: &Control,
    target: u16,
) -> Result<Scaled> {
    let measured = Measured {
        waiting: 0,
        active: 9,
        ..Measured::default()
    };
    Ok(store.scale_automatically(
        read,
        control,
        target,
        measured,
        &BTreeMap::new(),
        UnixMillis::now(),
    )?)
}

#[test]
fn test_manual_scale_replay_cannot_pause_resumed_policy_and_stale_proposal_is_fenced() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let stale = store.get_autoscale(original.id)?.ok_or("missing policy")?;
    let manual = RequestId::new();
    store.scale_workload("web", manual, 1, UnixMillis::now())?;
    assert!(matches!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Paused { .. }
    ));
    let resume = Mutation {
        request_id: RequestId::new(),
        action: Action::Resume,
    };
    store.put_autoscale("web", &resume, UnixMillis::now())?;
    store.scale_workload("web", manual, 1, UnixMillis::now())?;
    assert_eq!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Active
    );
    assert_eq!(scale(&mut store, &original, &stale, 2)?, Scaled::Superseded);
    assert_eq!(store.find_workload("web")?.desired_replicas, 1);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Active
    );
    store.put_autoscale("web", &resume, UnixMillis::now())?;
    assert_eq!(store.find_workload("web")?.revision, original.revision);
    Ok(())
}
