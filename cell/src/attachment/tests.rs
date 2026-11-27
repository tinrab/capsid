use std::{num::NonZeroU64, sync::Arc, time::Instant};

use cell_host::StateLayout;
use cell_model::{
    Category,
    management::{Observation, State},
    time::UnixMillis,
};
use cell_store::{NewInstance, testing::management::Fixture};

use super::*;
use crate::{cluster::testing::reporting, error, testing::Result};

fn target() -> Target {
    Target {
        node: NodeId::new(),
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
    }
}

fn session(node: NodeId) -> WorkerSession {
    WorkerSession {
        cluster: cell_model::ClusterId::new(),
        node,
        agent: cell_model::AgentTag {
            id: cell_model::AgentId::new(),
            generation: NonZeroU64::MIN,
        },
        controller_epoch: NonZeroU64::MIN,
    }
}

async fn queued(
    broker: &Arc<Broker>,
    target: Target,
) -> tokio::task::JoinHandle<error::Result<Channel>> {
    let owner = Arc::clone(broker);
    let task = tokio::spawn(async move {
        owner
            .open(
                target,
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application,
                },
            )
            .await
    });
    tokio::task::yield_now().await;
    task
}

#[tokio::test(start_paused = true)]
async fn test_unclaimed_tickets_fail_as_capacity_and_only_claimed_ones_become_uncertain() -> Result
{
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let unclaimed = queued(&broker, target.clone()).await;
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    tokio::time::advance(PENDING_TTL + Duration::from_millis(1)).await;
    let error = unclaimed.await?.err().ok_or("expected capacity failure")?;
    assert_eq!(error.category(), Category::Busy);
    assert!(error.to_string().contains("not started"));
    assert!(
        broker
            .claim(Claim {
                session: selected,
                ticket: tickets[0].id,
            })
            .is_err()
    );
    let claimed = queued(&broker, target).await;
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    let held = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    tokio::time::advance(PENDING_TTL + Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert!(!claimed.is_finished());
    tokio::time::advance(PREPARE_TTL).await;
    let error = claimed.await?.err().ok_or("expected uncertain failure")?;
    assert_eq!(error.category(), Category::TimedOut);
    assert!(error.to_string().contains("uncertain"));
    drop(held);
    broker.shutdown().await;
    Ok(())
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
async fn test_workspace_data_capacity_preserves_control_and_bounded_poll_bodies() -> Result {
    let broker = Arc::new(Broker::default());
    let destination = target();
    let selected = session(destination.node);
    let mut tasks = Vec::new();
    for _ in 0..workspace::data::NODE_LIMIT {
        let owner = Arc::clone(&broker);
        let target = destination.clone();
        tasks.push(tokio::spawn(async move {
            let attachment = WorkspaceAttachmentId::new();
            let id = WorkspaceGrantId::new();
            let grant = cell_protocol::workspace::GrantSpec {
                workspace: cell_model::WorkspaceId::new(),
                attachment,
                id,
                generation: 1,
                instance: InstanceId::new(),
                attempt: AttemptId::new(),
                storage_attempt: target.attempt,
                access: cell_protocol::workspace::Access::ReadOnly,
            };
            owner
                .open(
                    target,
                    Operation::WorkspaceData {
                        attachment,
                        id,
                        grant,
                    },
                )
                .await
        }));
    }
    tokio::task::yield_now().await;
    for _ in 0..MAX_STREAMS_PER_NODE {
        tasks.push(queued(&broker, destination.clone()).await);
    }
    assert_eq!(broker.usage()?.workspace_data, workspace::data::NODE_LIMIT);
    assert_eq!(broker.usage()?.pending, MAX_STREAMS_PER_NODE);
    let control: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
        ]),
    )?)?;
    assert_eq!(control.len(), MAX_STREAMS_PER_NODE);
    assert!(control.iter().all(|ticket| !ticket.operation.is_data()));
    let bytes = broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
            Capability::WorkspaceData,
        ]),
    )?;
    assert!(bytes.len() <= MAX_TICKET_BYTES);
    let tickets: Vec<Ticket> = serde_json::from_slice(&bytes)?;
    assert!(tickets.iter().any(|ticket| ticket.operation.is_data()));
    assert_eq!(
        tickets
            .iter()
            .filter(|ticket| !ticket.operation.is_data())
            .count(),
        MAX_STREAMS_PER_NODE
    );
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    assert_eq!(broker.usage()?.workspace_data, 0);
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_workspace_control_is_offered_only_to_a_capable_session() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let limited = session(target.node);
    let modern = session(target.node);
    let destination = target.clone();
    let owner = Arc::clone(&broker);
    let storage = tokio::spawn(async move {
        owner
            .open(
                destination.clone(),
                Operation::WorkspaceStorage {
                    request: cell_protocol::workspace::StorageRequest {
                        version: cell_protocol::VERSION,
                        storage_attempt: destination.attempt,
                        action: cell_protocol::workspace::StorageAction::Hello,
                    },
                },
            )
            .await
    });
    let logs = queued(&broker, target).await;
    let old: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        limited,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceData,
        ]),
    )?)?;
    assert_eq!(old.len(), 1);
    assert!(matches!(old[0].operation, Operation::Logs { .. }));
    let current: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        modern,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
            Capability::WorkspaceData,
        ]),
    )?)?;
    assert_eq!(current.len(), 1);
    assert!(matches!(
        current[0].operation,
        Operation::WorkspaceStorage { .. }
    ));
    for task in [logs, storage] {
        task.abort();
        assert!(task.await.is_err_and(|error| error.is_cancelled()));
    }
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_tickets_are_node_session_and_expiry_bound_and_claimed_once() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let task = queued(&broker, target.clone()).await;
    assert_eq!(
        broker.poll(
            session(NodeId::new()),
            &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
        )?,
        b"[]"
    );
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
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
    assert_eq!(
        broker.poll(
            session(target.node),
            &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
        )?,
        b"[]"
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
    let (stream, _peer) = tokio::io::duplex(64);
    claimed
        .response
        .send(Ok(stream))
        .map_err(|_| "receiver disappeared")?;
    let channel = task.await??;
    assert_eq!(
        broker.poll(
            selected,
            &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
        )?,
        b"[]"
    );
    drop(channel);
    assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
    assert!(claimed.cancel.is_cancelled());
    let expired = queued(&broker, target).await;
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    broker
        .entries
        .lock()
        .map_err(|_| "lock")?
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

#[tokio::test]
async fn test_pending_and_active_limits_release_on_cancellation_and_failure_without_affecting_other_nodes()
-> Result {
    let broker = Arc::new(Broker::default());
    let one = target();
    let mut tasks = Vec::new();
    for _ in 0..MAX_STREAMS_PER_NODE {
        tasks.push(queued(&broker, one.clone()).await);
    }
    assert_eq!(
        broker
            .open(
                one.clone(),
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application
                }
            )
            .await
            .err()
            .ok_or("expected capacity")?
            .category(),
        Category::Busy
    );
    let other = queued(&broker, target()).await;
    let selected = session(one.node);
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    let _ = claimed.response.send(Err(Error::conflict("blocked")));
    tokio::task::yield_now().await;
    assert!(tasks.iter().any(|task| task.is_finished()));
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    other.abort();
    let _ = other.await;
    assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
    broker.shutdown().await;
    assert!(
        broker
            .open(
                one,
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application
                }
            )
            .await
            .is_err()
    );
    Ok(())
}

#[test]
fn test_authoritative_attempt_checks_reject_foreign_nodes_unknown_attempts_and_stopped_execution()
-> Result {
    use cell_model::{InstanceSpec, ObservedState, OperationKind, RequestId};
    let directory = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&directory.path().controller_db())?;
    let node = NodeId::new();
    let spec: InstanceSpec = cell_store::testing::small_spec("remote");
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;
    let target = Target {
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    check(&store, &target, Access::Application)?;
    assert!(
        check(
            &store,
            &Target {
                node: NodeId::new(),
                ..target.clone()
            },
            Access::Application
        )
        .is_err()
    );
    assert!(
        check(
            &store,
            &Target {
                attempt: AttemptId::new(),
                ..target.clone()
            },
            Access::Logs
        )
        .is_err()
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(check(&store, &target, Access::Application).is_err());
    check(&store, &target, Access::Logs)?;
    Ok(())
}

#[test]
fn test_workspace_startup_admits_workspace_control_without_application_access() -> Result {
    use cell_model::{ObservedState, RequestId, StartupStage};

    let directory = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&directory.path().controller_db())?;
    let node = NodeId::new();
    let spec = cell_store::testing::small_spec("booting");
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
    )?;
    let target = Target {
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    assert!(check(&store, &target, Access::WorkspaceClient).is_err());
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Workspaces,
            reason: None,
        },
    )?;
    check(&store, &target, Access::WorkspaceClient)?;
    assert!(check(&store, &target, Access::Application).is_err());
    Ok(())
}

#[tokio::test]
async fn test_global_capacity_and_command_bytes_are_bounded_before_publication() -> Result {
    let broker = Arc::new(Broker::default());
    let mut tasks = Vec::new();
    for _ in 0..MAX_STREAMS {
        tasks.push(queued(&broker, target()).await);
    }
    let error = broker
        .open(
            target(),
            Operation::Logs {
                offset: 0,
                stream: LogStream::Application,
            },
        )
        .await
        .err()
        .ok_or("expected capacity")?;
    assert_eq!(error.category(), Category::Busy);
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    let error = broker
        .open(
            target(),
            Operation::Control {
                request_id: Uuid::new_v4().to_string(),
                action: cell_protocol::GuestAction::Exec {
                    argv: vec!["x".repeat(MAX_TICKET_BYTES)],
                    overrides: Default::default(),
                },
            },
        )
        .await
        .err()
        .ok_or("expected byte bound")?;
    assert_eq!(error.category(), Category::InvalidInput);
    assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_copy_tickets_are_offered_only_to_workers_that_can_serve_them() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let limited = session(target.node);
    let modern = session(target.node);
    let owner = Arc::clone(&broker);
    let destination = target.clone();
    let copy = tokio::spawn(async move {
        owner
            .open(
                destination,
                Operation::Copy {
                    request_id: RequestId::new(),
                    action: cell_protocol::copy::Action::Download {
                        path: b"/tmp/test".to_vec(),
                    },
                },
            )
            .await
    });
    let logs = queued(&broker, target).await;
    let old: Vec<Ticket> =
        serde_json::from_slice(&broker.poll(limited, &reporting(&[Capability::WorkspaceData]))?)?;
    assert_eq!(old.len(), 1);
    assert!(matches!(old[0].operation, Operation::Logs { .. }));
    let new: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        modern,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    assert_eq!(new.len(), 1);
    assert!(matches!(new[0].operation, Operation::Copy { .. }));
    assert!(
        broker
            .claim(Claim {
                session: limited,
                ticket: new[0].id
            })
            .is_err()
    );
    copy.abort();
    logs.abort();
    let _ = copy.await;
    let _ = logs.await;
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_managed_copy_requires_its_own_capability_before_a_ticket_is_offered() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let owner = Arc::clone(&broker);
    let task = tokio::spawn(async move {
        owner
            .open(
                target,
                Operation::ManagedCopy {
                    request_id: RequestId::new(),
                    action: cell_protocol::copy::Action::Download {
                        path: b"/tmp/test".to_vec(),
                    },
                },
            )
            .await
    });
    tokio::task::yield_now().await;
    assert_eq!(
        broker.poll(
            selected,
            &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
        )?,
        b"[]"
    );
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceData,
        ]),
    )?)?;
    assert_eq!(tickets.len(), 1);
    assert!(matches!(
        tickets[0].operation,
        Operation::ManagedCopy { .. }
    ));
    task.abort();
    let _ = task.await;
    broker.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn test_authorization_loss_cancels_a_half_open_relay_and_reclaims_its_slot() -> Result {
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let pending = queued(&broker, target).await;
    let tickets: Vec<Ticket> = serde_json::from_slice(&broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?)?;
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    let (wire, _worker) = tokio::io::duplex(64);
    claimed
        .response
        .send(Ok(wire))
        .map_err(|_| "receiver disappeared")?;
    let mut channel = pending.await??;
    let (mut frontend, _client) = tokio::io::duplex(64);
    let relay =
        tokio::spawn(
            async move { tokio::io::copy_bidirectional(&mut channel, &mut frontend).await },
        );
    tokio::task::yield_now().await;
    claimed.cancel.cancel();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), relay)
            .await??
            .is_err()
    );
    assert!(broker.entries.lock().map_err(|_| "lock")?.is_empty());
    broker.shutdown().await;
    Ok(())
}

#[test]
fn test_management_channel_requires_a_live_grant_and_never_authorizes_application_exec() -> Result {
    let mut f = Fixture::create()?;
    let mut request = f.request();
    request.now = UnixMillis::now();
    let lease = f.source.begin_management(&request, &f.report)?;
    let target = Target {
        node: lease.node,
        instance: lease.intent.instance,
        attempt: lease.intent.id,
    };
    assert!(check(&f.source, &target, Access::Management).is_err());
    f.deliver()?;
    check(&f.source, &target, Access::Management)?;
    assert!(check(&f.source, &target, Access::Application).is_err());
    assert!(check(&f.source, &target, Access::Logs).is_err());
    assert!(
        check(
            &f.source,
            &Target {
                node: NodeId::new(),
                ..target.clone()
            },
            Access::Management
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
    check(&f.source, &target, Access::Management)?;
    f.source.close_management(lease.intent.id)?;
    assert!(check(&f.source, &target, Access::Management).is_err());
    Ok(())
}
