use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, RequestId, Valid,
    event::{self, Kind, Query},
    project::CreateRequest,
    time::UnixMillis,
};
use capsid_store::{
    Scope,
    testing::{keyring, new_instance, node, spec, store},
};
use serde_json::json;

use super::*;

fn deploy(store: &mut ControllerStore, name: &str) -> Result {
    store.deploy_workload(
        RequestId::new(),
        Valid::create(serde_json::from_value(json!({
            "name": name, "kind": "service", "image": "hello", "egress": "none",
        }))?)?,
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_a_guest_reads_only_its_projects_events_of_the_kinds_it_declares() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = store()?;
    let key = keyring(&mut store)?;
    deploy(&mut store, "web")?;
    let other = store
        .create_project(
            &CreateRequest {
                request_id: RequestId::new(),
                path: "other".into(),
                kind: None,
                profile: None,
                labels: Default::default(),
            },
            UnixMillis::now(),
        )?
        .id;
    store.set_scope(Scope::Project(other));
    deploy(&mut store, "hidden")?;
    store.set_scope(Scope::All);

    let mut readers = 0;
    let mut reader = |events: &[Kind], query: Query| -> Result<GuestReply> {
        readers += 1;
        let instance = store
            .create_instance(new_instance(
                RequestId::new(),
                InstanceSpec {
                    events: events.iter().copied().collect(),
                    ..spec(format!("reader-{readers}"))
                },
            ))?
            .instance;
        let call = GuestCall {
            instance: instance.id,
            attempt: instance.attempt,
            script: None,
            operation: GuestOperation::Events(query),
        };
        Ok(execute(
            &StateRoot::new(root.path()),
            &mut store,
            &key,
            node(),
            &call,
            UnixMillis::now(),
        )?)
    };

    let GuestReply::Events(page) = reader(&[Kind::Workload], Query::default())? else {
        return Err("expected events".into());
    };
    assert_ne!(page.events, [] as [event::Event; 0]);
    assert!(page.events.iter().all(|event| event.kind == Kind::Workload));
    assert!(
        page.events
            .iter()
            .all(|event| event.name.as_deref() == Some("web"))
    );

    // Asking for a kind the spec does not declare narrows it away.
    let narrowed = Query {
        kinds: Some(Kind::Instance.to_string()),
        ..Query::default()
    };
    let GuestReply::Events(page) = reader(&[Kind::Workload], narrowed)? else {
        return Err("expected events".into());
    };
    assert_eq!(page.events, [] as [event::Event; 0]);

    assert!(reader(&[], Query::default()).is_err());
    Ok(())
}
