use std::{num::NonZeroU64, sync::Arc, time::Instant};

use capsid_cluster_protocol::Claim;
use capsid_core::{Category, sync, testing::Result};
use capsid_error::{self as error};
use capsid_model::{
    AttemptId, InstanceId, NodeId, ProjectId, WorkspaceGrantId,
    cluster::WorkerSession,
    logs::LogStream,
    management::{Observation, State},
    time::UnixMillis,
};
use capsid_placement::node::Capability;
use capsid_store::testing::{management::Fixture, new_instance, reporting, small_spec, store};
use tokio::{
    io::{self, AsyncReadExt as _},
    task, time,
};

use super::*;

fn target() -> Target {
    Target {
        project: ProjectId::DEFAULT,
        node: NodeId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

fn session(node: NodeId) -> WorkerSession {
    WorkerSession {
        cluster: capsid_model::ClusterId::new(),
        node,
        agent: capsid_model::AgentTag {
            id: capsid_model::AgentId::new(),
            generation: NonZeroU64::MIN,
        },
        controller_epoch: NonZeroU64::MIN,
    }
}

async fn queued(broker: &Arc<Broker>, target: Target) -> task::JoinHandle<error::Result<Channel>> {
    let owner = Arc::clone(broker);
    let task = tokio::spawn(async move {
        owner
            .open(
                target,
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application,
                    wait_ms: 0,
                },
            )
            .await
    });
    task::yield_now().await;
    task
}

#[test]
fn test_workspace_grant_has_one_owned_data_stream_until_drop() -> Result {
    let broker = Broker::default();
    let grant = WorkspaceGrantId::new();
    let first = broker.data_permit(grant)?;
    assert!(
        matches!(broker.data_permit(grant), Err(error) if error.category() == Category::Conflict)
    );
    drop(first);
    let _replacement = broker.data_permit(grant)?;
    Ok(())
}

#[tokio::test]
async fn test_tickets_are_node_session_and_expiry_bound_and_claimed_once() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let task = queued(&broker, target.clone()).await;
    assert!(
        broker
            .poll(
                session(NodeId::new()),
                &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
            )?
            .is_empty()
    );
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    assert_eq!(tickets.len(), 1);
    let id = tickets[0].id;
    assert!(
        broker
            .claim(Claim {
                session: session(target.node),
                ticket: id
            })
            .is_err()
    );
    assert!(
        broker
            .poll(
                session(target.node),
                &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
            )?
            .is_empty()
    );
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: id,
    })?;
    assert!(
        broker
            .claim(Claim {
                session: selected,
                ticket: id
            })
            .is_err()
    );
    let (stream, _peer) = io::duplex(64);
    claimed
        .response
        .send(Ok(stream))
        .map_err(|_| "receiver disappeared")?;
    let channel = task.await??;
    assert!(
        broker
            .poll(
                selected,
                &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
            )?
            .is_empty()
    );
    drop(channel);
    assert!(sync::lock(&broker.entries).is_empty());
    assert!(claimed.cancel.is_cancelled());
    let expired = queued(&broker, target).await;
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    sync::lock(&broker.entries)
        .get_mut(&tickets[0].id)
        .ok_or("missing ticket")?
        .deadline = Instant::now();
    assert!(
        broker
            .claim(Claim {
                session: selected,
                ticket: tickets[0].id
            })
            .is_err()
    );
    expired.abort();
    let _ = expired.await;
    broker.shutdown().await;
    Ok(())
}

#[test]
fn test_authoritative_attempt_checks_reject_foreign_nodes_unknown_attempts_and_stopped_execution()
-> Result {
    use capsid_model::{InstanceSpec, ObservedState, OperationKind, RequestId};
    let mut store = store()?;
    let node = NodeId::new();
    let spec: InstanceSpec = small_spec("remote");
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec).on(node))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
            changes: 0,
        },
        UnixMillis::now(),
    )?;
    let target = Target {
        project: ProjectId::DEFAULT,
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    check(&store, &target, Access::Application, UnixMillis::now())?;
    assert!(
        check(
            &store,
            &Target {
                project: ProjectId::DEFAULT,
                node: NodeId::new(),
                ..target.clone()
            },
            Access::Application,
            UnixMillis::now(),
        )
        .is_err()
    );
    assert!(
        check(
            &store,
            &Target {
                project: ProjectId::DEFAULT,
                attempt: AttemptId::new(),
                ..target.clone()
            },
            Access::Logs,
            UnixMillis::now(),
        )
        .is_err()
    );
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(check(&store, &target, Access::Application, UnixMillis::now()).is_err());
    check(&store, &target, Access::Logs, UnixMillis::now())?;
    Ok(())
}

// A ticket target is built from a selection, but the check must still refuse
// an attempt that ran in a different instance, whichever project owns it.
#[test]
fn test_attempt_checks_reject_an_attempt_of_another_instance() -> Result {
    use capsid_model::{ObservedState, RequestId};
    let mut store = store()?;
    let node = NodeId::new();
    let mut running = Vec::new();
    for name in ["owned", "foreign"] {
        let instance = store
            .create_instance(new_instance(RequestId::new(), small_spec(name)).on(node))?
            .instance;
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Running {
                application_ready: true,
                readiness: None,
                sidecars: Vec::new(),
                changes: 0,
            },
            UnixMillis::now(),
        )?;
        running.push(instance);
    }
    let crossed = Target {
        project: ProjectId::DEFAULT,
        node,
        instance: running[0].id,
        attempt: running[1].attempt,
    };
    for access in [Access::Application, Access::Logs] {
        assert!(check(&store, &crossed, access, UnixMillis::now()).is_err());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_revoking_a_node_ends_its_open_and_pending_attachments_only() -> Result {
    let broker = Arc::new(Broker::default());
    let revoked = target();
    let other = target();
    let selected = session(revoked.node);
    let open = queued(&broker, revoked.clone()).await;
    let tickets = broker.poll(selected, &reporting(&[]))?;
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    let (wire, _worker) = io::duplex(64);
    claimed
        .response
        .send(Ok(wire))
        .map_err(|_| "receiver disappeared")?;
    let mut channel = open.await??;
    let pending = queued(&broker, revoked).await;
    let survivor = queued(&broker, other).await;
    broker.revoke_node(selected.node);
    let mut byte = [0; 1];
    assert!(
        time::timeout(Duration::from_secs(1), channel.read(&mut byte))
            .await?
            .is_err()
    );
    assert!(pending.await?.is_err());
    assert_eq!(sync::lock(&broker.entries).len(), 1);
    survivor.abort();
    broker.shutdown().await;
    Ok(())
}

#[test]
fn test_management_channel_requires_a_live_grant_and_never_authorizes_application_exec() -> Result {
    let mut f = Fixture::create()?;
    let request = f.request()?;
    let now = UnixMillis::now();
    let lease = f.source.begin_management(&request, &f.report, now)?;
    let target = Target {
        project: ProjectId::DEFAULT,
        node: lease.node,
        instance: lease.intent.instance,
        attempt: lease.intent.id,
    };
    assert!(check(&f.source, &target, Access::Management, now).is_err());
    f.deliver()?;
    check(&f.source, &target, Access::Management, now)?;
    assert!(check(&f.source, &target, Access::Application, now).is_err());
    assert!(check(&f.source, &target, Access::Logs, now).is_err());
    assert!(
        check(
            &f.source,
            &Target {
                project: ProjectId::DEFAULT,
                node: NodeId::new(),
                ..target.clone()
            },
            Access::Management,
            now,
        )
        .is_err()
    );
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    // An immutable download may keep streaming after the application disk is free.
    check(&f.source, &target, Access::Management, now)?;
    f.source.close_management(lease.intent.id)?;
    assert!(check(&f.source, &target, Access::Management, now).is_err());
    Ok(())
}
