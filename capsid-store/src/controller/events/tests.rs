use capsid_core::testing::Result;
use capsid_model::{
    RequestId, Valid, event::Kind, project::CreateRequest, time::UnixMillis, workload::Spec,
};
use serde_json::json;

use super::*;
use crate::testing;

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

    let all = store.list_events(&every(Kind::ALL))?;
    let own = store.list_events(&EventFilter {
        scope: Scope::Project(other),
        ..every(Kind::ALL)
    })?;
    assert!(own.events.iter().all(|event| event.project == other));
    assert!(own.events.len() < all.events.len());
    assert_eq!(own.next, all.next);

    // Volumes changed nothing, but the cursor still passes every event.
    let volumes = store.list_events(&every(&[Kind::Volume]))?;
    assert_eq!(volumes.events, []);
    assert_eq!(volumes.next, all.next);
    let later = store.list_events(&EventFilter {
        after: Some(all.next),
        ..every(Kind::ALL)
    })?;
    assert!(later.events.is_empty() && !later.truncated);

    let named = store.list_events(&EventFilter {
        name: Some("nothing".into()),
        ..every(Kind::ALL)
    })?;
    assert_eq!(named.events, []);

    let first = store.list_events(&EventFilter {
        limit: 1,
        ..every(Kind::ALL)
    })?;
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.next, first.events[0].sequence);
    Ok(())
}
