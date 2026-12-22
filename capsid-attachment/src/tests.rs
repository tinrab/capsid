use std::{num::NonZeroU64, sync::Arc, time::Instant};

use capsid_cluster_protocol::Claim;
use capsid_core::{Category, sync, testing::Result, units};
use capsid_error::{self as error, Error};
use capsid_model::{
    AttemptId, InstanceId, NodeId, ProjectId, RequestId, WorkspaceAttachmentId, WorkspaceGrantId,
    cluster::WorkerSession,
    logs::LogStream,
    management::{Observation, State},
    time::UnixMillis,
};
use capsid_placement::node::Capability;
use capsid_protocol::{
    GuestAction, copy,
    workspace::{self, GrantSpec, StorageRequest},
};
use capsid_store::testing::{management::Fixture, new_instance, reporting, small_spec, store};
use tokio::{
    io::{self, AsyncReadExt as _},
    task, time,
};

use super::*;
use crate::ticket::MAX_OFFER_BYTES;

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

#[tokio::test(start_paused = true)]
async fn test_unclaimed_tickets_fail_as_capacity_and_only_claimed_ones_become_uncertain() -> Result
{
    let broker = Arc::new(Broker::default());
    let target = target();
    let selected = session(target.node);
    let unclaimed = queued(&broker, target.clone()).await;
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    time::advance(PENDING_TTL + Duration::from_millis(1)).await;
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
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    let held = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    time::advance(PENDING_TTL + Duration::from_millis(1)).await;
    task::yield_now().await;
    assert!(!claimed.is_finished());
    time::advance(PREPARE_TTL).await;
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
    for _ in 0..MAX_DATA_STREAMS_PER_NODE {
        let owner = Arc::clone(&broker);
        let target = destination.clone();
        tasks.push(tokio::spawn(async move {
            let attachment = WorkspaceAttachmentId::new();
            let id = WorkspaceGrantId::new();
            let grant = GrantSpec {
                workspace: capsid_model::WorkspaceId::new(),
                attachment,
                id,
                generation: 1,
                instance: InstanceId::new(),
                attempt: AttemptId::new(),
                storage_attempt: target.attempt,
                access: workspace::Access::ReadOnly,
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
    task::yield_now().await;
    for _ in 0..MAX_STREAMS_PER_PROJECT {
        tasks.push(queued(&broker, destination.clone()).await);
    }
    assert_eq!(broker.usage().workspace_data, MAX_DATA_STREAMS_PER_NODE);
    assert_eq!(broker.usage().pending, MAX_STREAMS_PER_PROJECT);
    let control = broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
        ]),
    )?;
    assert_eq!(control.len(), MAX_STREAMS_PER_PROJECT);
    assert!(control.iter().all(|ticket| !ticket.operation.is_data()));
    let tickets = broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
            Capability::WorkspaceData,
        ]),
    )?;
    assert!(serde_json::to_vec(&tickets)?.len() <= units::bytes_usize(MAX_OFFER_BYTES));
    // The worker has the control tickets from the first poll, and claims them.
    assert!(!tickets.is_empty());
    assert!(tickets.iter().all(|ticket| ticket.operation.is_data()));
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    assert_eq!(broker.usage().workspace_data, 0);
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
                    request: StorageRequest {
                        version: capsid_protocol::VERSION,
                        storage_attempt: destination.attempt,
                        action: workspace::StorageAction::Hello,
                    },
                },
            )
            .await
    });
    let logs = queued(&broker, target).await;
    let old = broker.poll(
        limited,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceData,
        ]),
    )?;
    assert_eq!(old.len(), 1);
    assert!(matches!(old[0].operation, Operation::Logs { .. }));
    let current = broker.poll(
        modern,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
            Capability::WorkspaceData,
        ]),
    )?;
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

async fn refusal(broker: &Arc<Broker>, target: Target) -> Result<Category> {
    let logs = Operation::Logs {
        offset: 0,
        stream: LogStream::Application,
        wait_ms: 0,
    };
    let error = broker
        .open(target, logs)
        .await
        .err()
        .ok_or("expected capacity")?;
    Ok(error.category())
}

#[tokio::test]
async fn test_pending_and_active_limits_release_on_cancellation_and_failure_without_affecting_other_nodes()
-> Result {
    let broker = Arc::new(Broker::default());
    let one = target();
    let mut tasks = Vec::new();
    let project = || Target {
        project: ProjectId::new(),
        ..one.clone()
    };
    // Two projects fill the worker, each up to its own limit.
    for target in [one.clone(), project()] {
        for _ in 0..MAX_STREAMS_PER_PROJECT {
            tasks.push(queued(&broker, target.clone()).await);
        }
        assert_eq!(refusal(&broker, target).await?, Category::Busy);
    }
    assert_eq!(broker.usage().pending, MAX_STREAMS_PER_NODE);
    assert_eq!(refusal(&broker, project()).await?, Category::Busy);
    let other = queued(&broker, target()).await;
    let selected = session(one.node);
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    let _ = claimed.response.send(Err(Error::conflict("blocked")));
    task::yield_now().await;
    assert!(tasks.iter().any(task::JoinHandle::is_finished));
    for task in tasks {
        task.abort();
        let _ = task.await;
    }
    other.abort();
    let _ = other.await;
    assert!(sync::lock(&broker.entries).is_empty());
    broker.shutdown().await;
    assert!(
        broker
            .open(
                one,
                Operation::Logs {
                    offset: 0,
                    stream: LogStream::Application,
                    wait_ms: 0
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

#[test]
fn test_workspace_startup_admits_workspace_control_without_application_access() -> Result {
    use capsid_model::{ObservedState, RequestId, StartupStage};
    let mut store = store()?;
    let node = NodeId::new();
    let spec = small_spec("booting");
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec).on(node))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
        UnixMillis::now(),
    )?;
    let target = Target {
        project: ProjectId::DEFAULT,
        node,
        instance: instance.id,
        attempt: instance.attempt,
    };
    assert!(check(&store, &target, Access::WorkspaceClient, UnixMillis::now()).is_err());
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Workspaces,
            reason: None,
        },
        UnixMillis::now(),
    )?;
    check(&store, &target, Access::WorkspaceClient, UnixMillis::now())?;
    assert!(check(&store, &target, Access::Application, UnixMillis::now()).is_err());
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
                wait_ms: 0,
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
                request_id: RequestId::new().to_string(),
                action: GuestAction::Exec {
                    argv: vec!["x".repeat(units::bytes_usize(MAX_TICKET_BYTES))],
                    overrides: Default::default(),
                },
            },
        )
        .await
        .err()
        .ok_or("expected byte bound")?;
    assert_eq!(error.category(), Category::InvalidInput);
    assert!(sync::lock(&broker.entries).is_empty());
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
                    action: copy::Action::Download {
                        path: b"/tmp/test".to_vec(),
                    },
                },
            )
            .await
    });
    let logs = queued(&broker, target).await;
    let old = broker.poll(limited, &reporting(&[Capability::WorkspaceData]))?;
    assert_eq!(old.len(), 1);
    assert!(matches!(old[0].operation, Operation::Logs { .. }));
    let new = broker.poll(
        modern,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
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
                    action: copy::Action::Download {
                        path: b"/tmp/test".to_vec(),
                    },
                },
            )
            .await
    });
    task::yield_now().await;
    assert!(
        broker
            .poll(
                selected,
                &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData])
            )?
            .is_empty()
    );
    let tickets = broker.poll(
        selected,
        &reporting(&[
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceData,
        ]),
    )?;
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
    let tickets = broker.poll(
        selected,
        &reporting(&[Capability::RemoteCopy, Capability::WorkspaceData]),
    )?;
    let claimed = broker.claim(Claim {
        session: selected,
        ticket: tickets[0].id,
    })?;
    let (wire, _worker) = io::duplex(64);
    claimed
        .response
        .send(Ok(wire))
        .map_err(|_| "receiver disappeared")?;
    let mut channel = pending.await??;
    let (mut frontend, _client) = io::duplex(64);
    let relay =
        tokio::spawn(async move { io::copy_bidirectional(&mut channel, &mut frontend).await });
    task::yield_now().await;
    claimed.cancel.cancel();
    assert!(
        time::timeout(Duration::from_secs(1), relay)
            .await??
            .is_err()
    );
    assert!(sync::lock(&broker.entries).is_empty());
    broker.shutdown().await;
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
    let mut request = f.request();
    let now = UnixMillis::now();
    request.now = now;
    let lease = f.source.begin_management(&request, &f.report)?;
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
