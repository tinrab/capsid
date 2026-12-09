mod native;

use std::{fs, num::NonZeroU64, thread, time::Instant};

use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, InstanceSpec, ObservedState, OperationKind, RequestId, RuntimeMode,
    execution::Delivery,
    management::Desired,
    time::UnixMillis,
    worker::{CleanupState, WorkerRecord},
};
use capsid_runtime::Drivers;
use capsid_store::NewInstance;
use capsid_worker::{Host, WorkerConfig};

use super::*;
use crate::enrolled::Enrolled;

fn drivers() -> Drivers {
    capsid_runtime::testing::drivers()
}

fn stopped(root: &StateRoot, drivers: Drivers) -> Result<(Worker, WorkerJournal, Delivery)> {
    let mut worker = Worker::open(WorkerConfig::new(Host::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        drivers,
    )))?;
    let (mut journal, session) = capsid_store::testing::enrolled_journal(&root.worker_db())?;
    let node = session.node;
    let mut source = capsid_store::testing::store()?;
    let spec = InstanceSpec {
        argv: vec!["/bin/false".to_owned()],
        ..capsid_store::testing::small_spec("managed")
    };
    let parent = source
        .create_instance(NewInstance::new(RequestId::new(), spec).on(node))?
        .instance;
    source.request_operation(parent.id, RequestId::new(), OperationKind::Stop)?;
    source.observe_instance(
        parent.id,
        parent.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let command = source.worker_command(node, None)?.ok_or("no command")?;
    let delivery = Delivery { session, command };
    journal.accept_execution(&delivery)?;
    journal.put(&WorkerRecord {
        instance: parent.id,
        attempt: parent.attempt,
        host_boot_id: capsid_host::boot_id()?,
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    // The runtime owns another connection to this exact journal.
    worker.reserve_auxiliary(Some(Default::default()));
    Ok((worker, journal, delivery))
}

fn grant(journal: &mut WorkerJournal, delivery: &mut Delivery) -> Result<Intent> {
    let now = UnixMillis::now();
    let action = capsid_protocol::copy::Action::Download {
        path: b"/tmp/result".to_vec(),
    };
    let intent = Intent {
        id: AttemptId::new(),
        instance: delivery.command.instance.id,
        source_attempt: delivery.command.instance.attempt,
        request: RequestId::new(),
        action_digest: protocol::action_digest(&action)?,
        created_at: now,
        expires_at: now.after(300000),
        runtime_image: None,
        temporary_bytes: capsid_protocol::copy::MAX_BYTES,
        desired: Desired::Open,
    };
    delivery.command.sequence =
        NonZeroU64::new(delivery.command.sequence.get() + 1).ok_or("zero sequence")?;
    delivery.command.management.push(intent.clone());
    journal.accept_execution(delivery)?;
    Ok(intent)
}

fn request(intent: &Intent) -> capsid_protocol::copy::Request {
    capsid_protocol::copy::Request {
        version: capsid_protocol::VERSION,
        attempt_id: intent.id,
        request_id: intent.request,
        action: capsid_protocol::copy::Action::Download {
            path: b"/tmp/result".to_vec(),
        },
    }
}

#[test]
fn test_never_launched_grant_is_released_on_recovery_without_creating_execution_files() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) =
        stopped(&StateRoot::new(root.path().join("node")), drivers())?;
    let intent = grant(&mut journal, &mut delivery)?;
    let runtime = Enrolled::start(worker, Default::default())?;
    assert!(Coordinator::fact(&journal, &intent)?.released());
    assert!(!journal.management_busy(intent.instance)?);
    assert!(
        !root
            .path()
            .join("node/attempts")
            .join(intent.id.to_string())
            .exists()
    );
    assert_eq!(
        journal.find_execution_instance(intent.instance)?.desired,
        DesiredState::Stopped
    );
    drop(runtime);
    Ok(())
}

#[test]
fn test_lost_recovery_metadata_after_launch_marker_refuses_startup_without_releasing_ownership()
-> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) =
        stopped(&StateRoot::new(root.path().join("node")), drivers())?;
    let intent = grant(&mut journal, &mut delivery)?;
    journal.start_management(intent.id)?;
    assert!(Enrolled::start(worker, Default::default()).is_err());
    assert!(!Coordinator::fact(&journal, &intent)?.terminated());
    assert!(journal.management_busy(intent.instance)?);
    Ok(())
}

#[test]
fn test_execution_artifacts_contradict_a_never_launched_grant_and_keep_the_disk_fenced() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) =
        stopped(&StateRoot::new(root.path().join("node")), drivers())?;
    let intent = grant(&mut journal, &mut delivery)?;
    fs::create_dir(
        root.path()
            .join("node/attempts")
            .join(intent.id.to_string()),
    )?;
    assert!(Enrolled::start(worker, Default::default()).is_err());
    assert!(journal.management_busy(intent.instance)?);
    assert!(!journal.management_started(intent.id)?);
    Ok(())
}

#[test]
fn test_cancelled_body_cannot_activate_a_pending_grant_and_source_close_releases_it() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) =
        stopped(&StateRoot::new(root.path().join("node")), drivers())?;
    let runtime = Enrolled::start(worker, Default::default())?;
    let intent = grant(&mut journal, &mut delivery)?;
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(
        runtime
            .management()
            .acquire(intent.id, request(&intent), cancel)
            .is_err()
    );
    assert!(!journal.management_started(intent.id)?);
    delivery.command.sequence =
        NonZeroU64::new(delivery.command.sequence.get() + 1).ok_or("zero sequence")?;
    delivery.command.management[0].desired = Desired::Closed;
    journal.accept_execution(&delivery)?;
    let deadline = Instant::now() + Duration::from_secs(3);
    while !Coordinator::fact(&journal, &intent)?.released() {
        assert!(Instant::now() < deadline, "source close did not converge");
        thread::sleep(Duration::from_millis(20));
    }
    drop(runtime);
    Ok(())
}
