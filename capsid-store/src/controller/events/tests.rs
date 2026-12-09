use capsid_core::testing::Result;
use capsid_model::{
    RequestId, Valid,
    event::{Change, Detail, Kind},
    project::CreateRequest,
    time::UnixMillis,
    workload::{Spec, State},
};
use serde_json::json;

use super::*;
use crate::{controller::workloads::update_workload, testing};

fn every(kinds: &[Kind]) -> EventFilter {
    EventFilter {
        scope: Scope::All,
        after: None,
        kinds: kinds.to_vec(),
        name: None,
        limit: u32::MAX,
    }
}

fn service() -> Result<Valid<Spec>> {
    let spec: Spec = serde_json::from_value(json!({
        "name": "web", "kind": "service", "image": "hello", "egress": "none",
    }))?;
    Ok(Valid::create(spec)?)
}

#[test]
fn test_a_workload_records_its_changes_once_and_in_order() -> Result {
    let mut store = testing::store()?;
    let mut workload = store.deploy_workload(RequestId::new(), service()?, UnixMillis::now())?;
    let instance = InstanceId::new();
    workload.replicas[0].state = State::Bound { instance };
    for _ in 0..2 {
        let tx = store.connection.write()?;
        update_workload(&tx, &workload, UnixMillis::now())?;
        tx.commit()?;
    }

    let replica = workload.replicas.remove(0);
    let tx = store.connection.write()?;
    update_workload(&tx, &workload, UnixMillis::now())?;
    tx.commit()?;
    store.remove_workload(
        "web",
        RequestId::new(),
        false,
        UnixMillis::now(),
        &testing::boot(),
    )?;
    store.finish_workload_removal(workload.id, UnixMillis::now())?;

    let events = store.list_events(&every(&[Kind::Workload]))?.events;
    assert!(
        events
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    assert_eq!(events[0].change, Change::Created);
    assert_eq!(events[0].name.as_deref(), Some("web"));
    assert_eq!(events[0].project_name.as_deref(), Some("default"));
    // The second, identical write appended nothing.
    assert_eq!(
        events[1].details,
        vec![Detail::ReplicaBound {
            replica: replica.id,
            ordinal: replica.ordinal,
            revision: replica.revision,
            instance,
        }]
    );
    assert_eq!(
        events[2].details,
        vec![Detail::ReplicaRemoved {
            replica: replica.id,
            ordinal: replica.ordinal,
        }]
    );
    let states = events[3..]
        .iter()
        .map(|event| (event.change, event.state.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        states,
        [(Change::Updated, "deleting"), (Change::Removed, "removed")]
    );
    Ok(())
}

#[test]
fn test_a_reader_sees_only_its_projects_and_kinds_and_moves_past_the_rest() -> Result {
    let mut store = testing::store()?;
    let other = store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: "team-a".into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::from_ms(1),
        )?
        .id;
    store.deploy_workload(RequestId::new(), service()?, UnixMillis::now())?;
    store.set_scope(Scope::Project(other));
    store.deploy_workload(RequestId::new(), service()?, UnixMillis::now())?;

    let all = store.list_events(&every(&Kind::ALL))?;
    let own = store.list_events(&EventFilter {
        scope: Scope::Project(other),
        ..every(&Kind::ALL)
    })?;
    assert!(own.events.iter().all(|event| event.project == other));
    assert!(own.events.len() < all.events.len());
    assert_eq!(own.next, all.next);

    // Volumes changed nothing, but the cursor still passes every event.
    let volumes = store.list_events(&every(&[Kind::Volume]))?;
    assert!(volumes.events.is_empty());
    assert_eq!(volumes.next, all.next);
    let later = store.list_events(&EventFilter {
        after: Some(all.next),
        ..every(&Kind::ALL)
    })?;
    assert!(later.events.is_empty() && !later.truncated);

    let named = store.list_events(&EventFilter {
        name: Some("nothing".into()),
        ..every(&Kind::ALL)
    })?;
    assert!(named.events.is_empty());

    let first = store.list_events(&EventFilter {
        limit: 1,
        ..every(&Kind::ALL)
    })?;
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.next, first.events[0].sequence);
    Ok(())
}

#[test]
fn test_old_events_are_dropped_and_a_reader_behind_them_is_told() -> Result {
    let mut store = testing::store()?;
    store.connection.execute_unreplicated(
        "INSERT INTO events (sequence, at, project, kind, object, record)
        VALUES (5, 0, ?1, 'workload', 'old', '{}')",
        rusqlite::params![ProjectId::DEFAULT],
    )?;
    store.deploy_workload(RequestId::new(), service()?, UnixMillis::now())?;
    let page = store.list_events(&EventFilter {
        after: Some(1),
        ..every(&Kind::ALL)
    })?;
    assert!(page.truncated);
    assert!(page.events.iter().all(|event| event.sequence > 5));
    assert!(!page.events.is_empty());
    Ok(())
}
