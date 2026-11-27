use std::{collections::BTreeSet, fs, slice};

use cell_model::{ClusterId, OperationKind, RequestId, Runtime, time::UnixMillis};
use cell_model::cluster::WorkerSession;

use super::*;
use crate::{
    execution::{Command, Delivery},
    host::StateLayout,
    node::{Capability, Capacity, Scheduling},
    placement::Candidate,
    store::{NewInstance, WorkerJournal, controller::placement, worker::execution},
    testing::Result,
    worker::{CleanupState, WorkerRecord},
};

struct Fixture {
    root: tempfile::TempDir,
    source: ControllerStore,
    worker: WorkerJournal,
    delivery: Delivery,
    report: Report,
}

impl Fixture {
    fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let mut source = ControllerStore::open(&root.path().controller_db())?;
        let mut worker = WorkerJournal::open(&root.path().worker_db())?;
        let node = worker.node_id()?;
        let cluster = ClusterId::new();
        worker.join_cluster(cluster, &"c".repeat(64), cell_model::cluster::Role::Worker)?;
        let agent = worker.begin_agent()?.tag;
        worker.accept_controller_epoch(NonZeroU64::MIN)?;
        let spec = serde_json::from_value(
            serde_json::json!({"name":"managed","image":format!("sha256:{}", "a".repeat(64)),"argv":["/bin/application"],"environment":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
        )?;
        let parent = source
            .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
            .instance;
        source.request_operation(parent.id, RequestId::new(), OperationKind::Stop)?;
        let command = source
            .worker_command(node, None)?
            .ok_or("no stopped command")?;
        let delivery = Delivery {
            session: WorkerSession {
                cluster,
                node,
                agent,
                controller_epoch: NonZeroU64::MIN,
            },
            command,
        };
        worker.accept_execution(&delivery)?;
        source.worker_command(node, worker.get_execution_receipt()?.as_ref())?;
        worker.put(&WorkerRecord {
            instance: parent.id,
            attempt: parent.attempt,
            host_boot_id: "test".into(),
            supervisor: None,
            observed: ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(7)),
            },
            cleanup: CleanupState::TerminationConfirmed,
        })?;
        worker.observe_execution(
            parent.id,
            parent.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(7)),
            },
        )?;
        let report = Report {
            peer_network: None,
            ingress: None,
            capabilities: [
                Capability::Management,
                Capability::RemoteCopy,
                Capability::Attachments,
                Capability::Execution,
            ]
            .into(),
            execution_error: None,
            id: node,
            boot_id: "test".into(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            diagnostic_unjailed: true,
            minimum_isolation: Default::default(),
            scheduling: Some(Scheduling {
                labels: Default::default(),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
            }),
            capacity: Capacity {
                storage_total_bytes: 8 * 1024 * 1024 * 1024,
                logical_cpus: 1,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_available_bytes: 8 * 1024 * 1024 * 1024,
                gpus: Default::default(),
            },
        };
        let mut fixture = Self {
            root,
            source,
            worker,
            delivery,
            report,
        };
        fixture.send_observation()?;
        Ok(fixture)
    }

    fn request(&self) -> protocol::Request {
        protocol::Request {
            instance: self.delivery.command.instance.id,
            expected_attempt: self.delivery.command.instance.attempt,
            request: RequestId::new(),
            action: cell_protocol::copy::Action::Upload {
                path: "/data/result".into(),
                identity: cell_protocol::ContentDigest::of(b"b"),
            },
            runtime_image: Some(crate::testing::image_id('d')),
            temporary_bytes: cell_files::MAX_BYTES,
            now_ms: UnixMillis::from_ms(1000),
        }
    }

    fn deliver(&mut self) -> Result<Command> {
        let command = self
            .source
            .worker_command(
                self.report.id,
                self.worker.get_execution_receipt()?.as_ref(),
            )?
            .ok_or("no new command")?;
        self.delivery.command = command.clone();
        self.worker.accept_execution(&self.delivery)?;
        self.source.worker_command(
            self.report.id,
            self.worker.get_execution_receipt()?.as_ref(),
        )?;
        Ok(command)
    }

    fn send_observation(&mut self) -> Result {
        for observation in self.worker.list_execution_observations()? {
            self.source
                .worker_observation(self.report.id, &observation)?;
            self.worker.acknowledge_execution(
                observation.instance.id,
                observation.instance.attempt,
                observation.sequence,
            )?;
        }
        Ok(())
    }

    fn grant(&mut self) -> Result<(protocol::Request, ManagementLease)> {
        let request = self.request();
        let lease = self.source.begin_management(&request, &self.report)?;
        self.deliver()?;
        self.send_observation()?;
        Ok((request, lease))
    }
}

#[test]
fn test_offline_recovery_requires_management_release_after_vm_termination() -> Result {
    let mut f = Fixture::create()?;
    fs::write(f.root.path().join("daemon.lock"), b"")?;
    crate::store::open(
        &f.root.path().join("images.db"),
        crate::store::Database::Images,
    )?;
    assert!(crate::recovery::inspect(f.root.path())?.quiescent);
    let (_, lease) = f.grant()?;
    for state in [
        State::Terminated {
            error: None,
            receipt: None,
        },
        State::Released {
            error: None,
            receipt: None,
        },
    ] {
        let before = crate::recovery::inspect(f.root.path())?;
        assert!(!before.quiescent);
        assert!(before.blockers.iter().any(|blocker| matches!(blocker,
            crate::recovery::Blocker::RemoteManagement { attempt, .. } if *attempt == lease.intent.id)));
        f.worker.observe_management(&Observation {
            id: lease.intent.id,
            state,
        })?;
        f.send_observation()?;
    }
    assert!(crate::recovery::inspect(f.root.path())?.quiescent);
    Ok(())
}

#[test]
fn test_management_grant_replay_blocks_lifecycle_until_termination_and_preserves_app_result()
-> Result {
    let mut f = Fixture::create()?;
    let request = f.request();
    let lease = f.source.begin_management(&request, &f.report)?;
    let mut retry = request.clone();
    retry.now_ms = retry.now_ms.after(1000);
    assert_eq!(
        f.source.begin_management(&retry, &f.report)?.intent,
        lease.intent
    );
    assert!(!f.source.management_accepted(lease.intent.id)?);
    let original = f.source.find_instance("managed")?;
    for action in [OperationKind::Start, OperationKind::Remove] {
        assert!(matches!(
            f.source
                .request_operation(original.id, RequestId::new(), action),
            Err(StoreError::Busy(_))
        ));
    }
    let command = f.deliver()?;
    assert_eq!(
        command.management.as_slice(),
        slice::from_ref(&lease.intent)
    );
    assert!(f.source.management_accepted(lease.intent.id)?);
    assert!(f.worker.management_busy(original.id)?);
    assert!(crate::worker::IntentStore::management_busy(
        &f.worker,
        original.id
    )?);
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Ready,
    })?;
    f.send_observation()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    assert!(!f.worker.management_confirmed(lease.intent.id)?);
    assert!(matches!(
        f.source
            .request_operation(original.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Busy(_))
    ));
    f.send_observation()?;
    assert!(f.worker.management_confirmed(lease.intent.id)?);
    let unchanged = f.source.find_instance("managed")?;
    assert_eq!(unchanged.attempt, original.attempt);
    assert_eq!(unchanged.observed, original.observed);
    assert_eq!(unchanged.spec.argv, ["/bin/application"]);
    assert_eq!(f.source.list_management_images()?, ["d".repeat(64)]);
    f.source
        .request_operation(original.id, RequestId::new(), OperationKind::Start)?;
    f.deliver()?;
    assert_eq!(
        f.worker.find_execution_instance(original.id)?.desired,
        DesiredState::Running
    );
    Ok(())
}

#[test]
fn test_malformed_batch_cannot_partially_release_source_disk_or_change_parent_facts() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    let mut message = f.worker.list_execution_observations()?.remove(0);
    message.management.push(Observation {
        id: AttemptId::new(),
        state: State::Released {
            error: None,
            receipt: None,
        },
    });
    let before = f.source.find_instance("managed")?.observed;
    assert!(f.source.worker_observation(f.report.id, &message).is_err());
    assert_eq!(
        f.source.find_management_lease(lease.intent.id)?.state,
        State::Reserved
    );
    assert_eq!(f.source.find_instance("managed")?.observed, before);
    f.send_observation()?;
    assert!(
        f.source
            .find_management_lease(lease.intent.id)?
            .state
            .terminated()
    );
    Ok(())
}

#[test]
fn test_source_reconstruction_and_worker_reopen_preserve_close_and_unproven_ownership() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    f.source.close_management(lease.intent.id)?;
    f.deliver()?;
    f.send_observation()?;
    let controller = f.root.path().controller_db();
    drop(f.source);
    fs::remove_file(&controller)?;
    f.source = ControllerStore::open(&controller)?;
    drop(f.worker);
    f.worker = WorkerJournal::open(&f.root.path().worker_db())?;
    assert_eq!(
        f.source
            .find_management_lease(lease.intent.id)?
            .intent
            .desired,
        Desired::Closed
    );
    assert_eq!(
        f.worker.list_management_intents()?.remove(0).desired,
        Desired::Closed
    );
    assert!(f.worker.management_busy(request.instance)?);
    assert!(f.source.begin_management(&request, &f.report).is_err());
    assert_eq!(
        f.source.connection.query_row(
            "SELECT COUNT(*) FROM copy_requests WHERE request = ?1",
            [request.request],
            |row| row.get::<_, i64>(0)
        )?,
        1
    );
    Ok(())
}

#[test]
fn test_worker_refuses_reopen_mutation_dropped_ownership_and_application_id_collision() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    let original = f.delivery.clone();
    for mutation in 0..4 {
        let mut next = original.clone();
        next.command.sequence = execution::next(original.command.sequence)?;
        match mutation {
            0 => next.command.management.clear(),
            1 => next.command.management[0].expires_ms += 1,
            2 => next.command.instance.desired = DesiredState::Running,
            _ => next.command.management[0].id = original.command.instance.attempt,
        }
        assert!(f.worker.accept_execution(&next).is_err());
        assert!(f.worker.management_busy(original.command.instance.id)?);
        assert_eq!(
            f.worker
                .get_execution_receipt()?
                .ok_or("lost head")?
                .sequence,
            original.command.sequence
        );
    }
    f.source.close_management(lease.intent.id)?;
    f.deliver()?;
    let mut reopen = f.delivery.clone();
    reopen.command.sequence = execution::next(reopen.command.sequence)?;
    reopen.command.management[0].desired = Desired::Open;
    assert!(f.worker.accept_execution(&reopen).is_err());
    Ok(())
}

#[test]
fn test_receipt_becomes_replayable_only_with_matching_termination_proof_and_exact_ack() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    let receipt = cell_protocol::copy::Receipt {
        request_id: request.request.to_string(),
        identity: cell_protocol::ContentDigest::of(b"b"),
        entries: 1,
        bytes: 5,
    };
    assert!(
        f.source
            .cached_management_upload(request.instance, request.request, &request.action)?
            .is_none()
    );
    let mut invalid = receipt.clone();
    invalid.request_id = RequestId::new().to_string();
    assert!(
        f.worker
            .record_management_receipt(lease.intent.id, &invalid)
            .is_err()
    );
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    invalid = receipt.clone();
    invalid.identity = cell_protocol::ContentDigest::of(b"e");
    assert!(
        f.worker
            .record_management_receipt(lease.intent.id, &invalid)
            .is_err()
    );
    assert!(
        f.worker
            .observe_management(&Observation {
                id: lease.intent.id,
                state: State::Terminated {
                    error: None,
                    receipt: None
                }
            })
            .is_err()
    );
    let stale = f.worker.list_execution_observations()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: Some(receipt.clone()),
        },
    })?;
    for message in stale {
        assert!(!f.worker.acknowledge_execution(
            message.instance.id,
            message.instance.attempt,
            message.sequence
        )?);
    }
    assert!(!f.worker.management_confirmed(lease.intent.id)?);
    f.send_observation()?;
    assert_eq!(
        f.source
            .cached_management_upload(request.instance, request.request, &request.action)?,
        Some(receipt.clone())
    );
    assert!(f.worker.management_confirmed(lease.intent.id)?);
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    assert!(
        f.worker
            .observe_management(&Observation {
                id: lease.intent.id,
                state: State::Terminated {
                    error: Some("changed".into()),
                    receipt: Some(receipt)
                }
            })
            .is_err()
    );
    Ok(())
}

#[test]
fn test_released_helper_is_retired_and_cannot_reappear_as_helper_or_application() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Released {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    assert!(f.source.list_management_images()?.is_empty());
    let dropped = f.deliver()?;
    assert!(dropped.management.is_empty());
    assert!(f.worker.list_management_intents()?.is_empty());
    let mut resurrect = f.delivery.clone();
    resurrect.command.sequence = execution::next(dropped.sequence)?;
    resurrect.command.management = vec![lease.intent.clone()];
    assert!(f.worker.accept_execution(&resurrect).is_err());
    f.source.request_operation(
        lease.intent.instance,
        RequestId::new(),
        OperationKind::Start,
    )?;
    let mut next = f
        .source
        .worker_command(f.report.id, f.worker.get_execution_receipt()?.as_ref())?
        .ok_or("no start")?;
    next.instance.attempt = lease.intent.id;
    let current = next
        .attempts
        .iter_mut()
        .find(|attempt| attempt.id != lease.intent.source_attempt)
        .ok_or("no current attempt")?;
    current.id = lease.intent.id;
    resurrect.command = next;
    assert!(f.worker.accept_execution(&resurrect).is_err());
    Ok(())
}

#[test]
fn test_expiration_closes_without_releasing_disk_and_missing_worker_projection_is_not_recreated()
-> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.source.expire_management(UnixMillis::from_ms(lease.intent.expires_ms))?;
    f.source
        .expire_management(UnixMillis::from_ms(lease.intent.expires_ms + 1))?;
    let closed = f.source.find_management_lease(lease.intent.id)?;
    assert_eq!(closed.intent.desired, Desired::Closed);
    assert_eq!(closed.intent.expires_ms, lease.intent.expires_ms);
    assert!(matches!(
        f.source.request_operation(
            lease.intent.instance,
            RequestId::new(),
            OperationKind::Remove
        ),
        Err(StoreError::Busy(_))
    ));
    f.worker
        .connection
        .execute("DROP TABLE execution_management", [])?;
    drop(f.worker);
    assert!(WorkerJournal::open(&f.root.path().worker_db()).is_err());
    Ok(())
}

#[test]
fn test_old_capability_insufficient_memory_and_disk_refuse_before_upload_binding() -> Result {
    let mut f = Fixture::create()?;
    let request = f.request();
    for failure in 0..3 {
        let mut report = f.report.clone();
        match failure {
            0 => {
                report.capabilities.remove(&Capability::Management);
            }
            1 => report.capacity.memory_total_mib = 512,
            _ => report.capacity.storage_available_bytes = 512 * 1024 * 1024,
        }
        assert!(f.source.begin_management(&request, &report).is_err());
        assert!(f.source.list_management_images()?.is_empty());
        assert_eq!(
            f.source
                .connection
                .query_row("SELECT count(*) FROM copy_requests", [], |row| row
                    .get::<_, i64>(0))?,
            0
        );
    }
    // One CPU is enough: management replaces the stopped one-CPU application.
    f.source.begin_management(&request, &f.report)?;
    Ok(())
}

#[test]
fn test_failed_cleanup_never_becomes_a_successful_cached_upload() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    let receipt = cell_protocol::copy::Receipt {
        request_id: request.request.to_string(),
        identity: cell_protocol::ContentDigest::of(b"b"),
        entries: 1,
        bytes: 5,
    };
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: Some("helper ended without clean result".into()),
            receipt: Some(receipt),
        },
    })?;
    f.send_observation()?;
    assert!(
        f.source
            .cached_management_upload(request.instance, request.request, &request.action)?
            .is_none()
    );
    Ok(())
}

#[test]
fn test_empty_management_fields_preserve_existing_wire_bytes_and_command_fingerprint() -> Result {
    let mut f = Fixture::create()?;
    let command = &f.delivery.command;
    let bytes = serde_json::to_vec(command)?;
    let mut legacy = serde_json::to_value(command)?;
    assert!(legacy.get("management").is_none());
    legacy
        .as_object_mut()
        .ok_or("not object")?
        .insert("management".into(), serde_json::json!([]));
    let parsed: Command = serde_json::from_value(legacy)?;
    assert_eq!(bytes, serde_json::to_vec(&parsed)?);
    assert!(
        f.source
            .worker_command(f.report.id, f.worker.get_execution_receipt()?.as_ref())?
            .is_none()
    );
    let observation = crate::execution::Observation {
        management: Vec::new(),
        collected: Vec::new(),
        sequence: NonZeroU64::MIN,
        command_sequence: NonZeroU64::MIN,
        instance: command.instance.clone(),
        ownership: None,
        completion: None,
    };
    assert!(
        serde_json::to_value(observation)?
            .get("management")
            .is_none()
    );
    Ok(())
}

#[test]
fn test_scratch_slots_survive_termination_and_released_slot_can_be_replaced_in_one_command()
-> Result {
    let mut f = Fixture::create()?;
    let (_, first) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: first.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let (_, second) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: second.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let third = f.request();
    assert!(matches!(
        f.source.begin_management(&third, &f.report),
        Err(StoreError::Busy(_))
    ));
    assert_eq!(f.worker.list_management_intents()?.len(), 2);
    f.worker.observe_management(&Observation {
        id: first.intent.id,
        state: State::Released {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let grant = f.source.begin_management(&third, &f.report)?;
    let command = f.deliver()?;
    assert_eq!(command.management.len(), 2);
    assert!(
        !command
            .management
            .iter()
            .any(|intent| intent.id == first.intent.id)
    );
    assert!(
        command
            .management
            .iter()
            .any(|intent| intent.id == grant.intent.id)
    );
    assert_eq!(f.worker.list_management_intents()?.len(), 2);
    Ok(())
}

#[test]
fn test_stale_application_and_unproven_cleanup_are_rejected_before_a_grant_or_upload_binding()
-> Result {
    let mut f = Fixture::create()?;
    let mut request = f.request();
    request.expected_attempt = AttemptId::new();
    assert!(f.source.begin_management(&request, &f.report).is_err());
    request = f.request();
    // A terminal guest observation without worker cleanup proof is insufficient.
    let mut message = f.worker.list_execution_observations()?;
    assert!(message.is_empty());
    let parent = f.worker.find_execution_instance(request.instance)?;
    f.worker.put(&WorkerRecord {
        instance: parent.id,
        attempt: parent.attempt,
        host_boot_id: "test".into(),
        supervisor: None,
        observed: parent.observed.clone(),
        cleanup: CleanupState::Pending,
    })?;
    message = f.worker.list_execution_observations()?;
    assert_eq!(message.len(), 1);
    f.send_observation()?;
    assert!(f.source.begin_management(&request, &f.report).is_err());
    assert_eq!(
        f.source
            .connection
            .query_row("SELECT count(*) FROM copy_requests", [], |row| row
                .get::<_, i64>(0))?,
        0
    );
    Ok(())
}

#[test]
fn test_placement_charges_management_memory_until_termination_and_scratch_until_release() -> Result
{
    for memory_bound in [true, false] {
        let mut f = Fixture::create()?;
        let mut report = f.report.clone();
        report.capacity.logical_cpus = 2;
        if memory_bound {
            report.capacity.memory_total_mib = 512 + 600;
        } else {
            report.capacity.storage_available_bytes = (512 + 300) * 1024 * 1024;
        }
        let spec = f.source.find_instance("managed")?.spec;
        let candidates = [Candidate {
            node: report.id,
            report: report.clone(),
        }];
        assert_eq!(
            placement::select(&f.source.connection, RequestId::new(), &spec, &candidates)?,
            report.id
        );
        let request = f.request();
        let lease = f.source.begin_management(&request, &report)?;
        f.deliver()?;
        assert!(matches!(
            placement::select(&f.source.connection, RequestId::new(), &spec, &candidates),
            Err(StoreError::Busy(_))
        ));
        f.worker.observe_management(&Observation {
            id: lease.intent.id,
            state: State::Terminated {
                error: None,
                receipt: None,
            },
        })?;
        f.send_observation()?;
        let after = placement::select(&f.source.connection, RequestId::new(), &spec, &candidates);
        if memory_bound {
            assert_eq!(after?, report.id);
        } else {
            assert!(matches!(after, Err(StoreError::Busy(_))));
        }
        f.worker.observe_management(&Observation {
            id: lease.intent.id,
            state: State::Released {
                error: None,
                receipt: None,
            },
        })?;
        f.send_observation()?;
        assert_eq!(
            placement::select(&f.source.connection, RequestId::new(), &spec, &candidates)?,
            report.id
        );
    }
    Ok(())
}

#[test]
fn test_management_channel_requires_a_live_grant_and_never_authorizes_application_exec() -> Result {
    use crate::{
        attachment::{Access, Target},
        cluster::attachments::check,
    };
    let mut f = Fixture::create()?;
    let mut request = f.request();
    request.now_ms = UnixMillis::now();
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

#[test]
fn test_missing_current_launch_marker_is_refused_without_silently_repairing_ownership() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.start_management(lease.intent.id)?;
    f.worker.connection.execute(
        "UPDATE execution_management SET record=json_remove(record,'$.started')",
        [],
    )?;
    drop(f.worker);
    assert!(WorkerJournal::open(&f.root.path().worker_db()).is_err());
    let raw = Connection::open(f.root.path().worker_db())?;
    assert!(raw.query_row(
        "SELECT json_type(record,'$.started') IS NULL FROM execution_management",
        [],
        |row| row.get::<_, bool>(0)
    )?);
    Ok(())
}
