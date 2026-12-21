use std::{
    io,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use capsid_authority::Commits;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, RequestId, Valid,
    event::{self, Kind, Query},
    private_network::{DnsLabel, ServiceView},
    project::CreateRequest,
    time::UnixMillis,
};
use capsid_store::{
    Scope,
    testing::{keyring, new_instance, node, spec, store},
};
use serde_json::json;
use tokio::time;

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

fn view(name: &DnsLabel, version: &str) -> GuestReply {
    GuestReply::Service(ServiceView {
        name: name.clone(),
        address: Ipv4Addr::new(198, 19, 0, 1),
        ports: Vec::new(),
        ready: 1,
        wakes: false,
        ordinals: Vec::new(),
        holder: None,
        version: version.into(),
    })
}

#[tokio::test]
async fn test_a_service_read_waits_until_its_ready_set_changes() -> Result {
    let commits = Arc::new(Commits::default());
    let changed = Arc::new(AtomicBool::new(false));
    let change = {
        let (commits, changed) = (Arc::clone(&commits), Arc::clone(&changed));
        tokio::spawn(async move {
            // A commit that changes nothing the reader sees wakes it once.
            time::sleep(Duration::from_millis(100)).await;
            commits.changed();
            time::sleep(Duration::from_millis(100)).await;
            changed.store(true, Ordering::SeqCst);
            commits.changed();
        })
    };
    let call = GuestCall {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        script: None,
        operation: GuestOperation::Service {
            name: "db".into(),
            after: Some("first".into()),
            wait_ms: 5_000,
        },
    };
    let name: DnsLabel = "db".parse()?;
    let started = Instant::now();
    let reply = decide_waiting(&commits, &call, || {
        let changed = Arc::clone(&changed);
        let name = name.clone();
        async move {
            let version = if changed.load(Ordering::SeqCst) {
                "second"
            } else {
                "first"
            };
            Ok::<_, io::Error>(view(&name, version))
        }
    })
    .await?;
    change.await.map_err(io::Error::other)?;
    assert!(matches!(reply, GuestReply::Service(view) if view.version == "second"));
    assert!(started.elapsed() < Duration::from_secs(4));
    Ok(())
}
