use std::{error::Error, fs, num::NonZeroU64, path::Path, thread, time::Instant};

use super::*;
use crate::{
    cluster::Role,
    domain::{ClusterId, DesiredState, InstanceSpec, ObservedState, OperationKind, RequestId},
    execution::Delivery,
    host::StateLayout,
    runtime::Firecracker,
    store::{ControllerStore, NewInstance},
    supervisor::RuntimeMode,
    worker::{CleanupState, DriverPaths, Runtime, WorkerConfig, WorkerRecord},
};

type Result = std::result::Result<(), Box<dyn Error>>;

fn paths() -> DriverPaths {
    DriverPaths {
        cell: "/unused/cell".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    }
}

fn stopped(
    root: &Path,
    paths: DriverPaths,
) -> std::result::Result<(Worker, WorkerJournal, Delivery), Box<dyn Error>> {
    let mut worker = Worker::open(WorkerConfig::new(
        root.into(),
        RuntimeMode::DiagnosticUnjailed,
        paths,
    ))?;
    let mut journal = WorkerJournal::open(&root.worker_db())?;
    let node = journal.node_id()?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &"c".repeat(64), Role::Worker)?;
    let agent = journal.begin_agent()?.tag;
    journal.accept_controller_epoch(NonZeroU64::MIN)?;
    let mut source = ControllerStore::open(Path::new(":memory:"))?;
    let spec: InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":"managed","image":"a".repeat(64),"argv":["/bin/false"],"environment":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
    )?;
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
    let delivery = Delivery {
        cluster,
        node,
        agent,
        controller_epoch: NonZeroU64::MIN,
        command,
    };
    journal.accept_execution(&delivery)?;
    journal.put(&WorkerRecord {
        instance: parent.id,
        attempt: parent.attempt,
        host_boot_id: host::boot_id()?,
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    // The runtime owns another connection to this exact journal.
    worker.reserve_auxiliary(Some(Default::default()));
    Ok((worker, journal, delivery))
}

fn grant(
    journal: &mut WorkerJournal,
    delivery: &mut Delivery,
) -> std::result::Result<Intent, Box<dyn Error>> {
    let now = host::unix_millis()?;
    let action = cell_protocol::copy::Action::Download {
        path: b"/tmp/result".to_vec(),
    };
    let intent = Intent {
        id: AttemptId::new(),
        instance: delivery.command.instance.id,
        source_attempt: delivery.command.instance.attempt,
        request: RequestId::new(),
        action_digest: protocol::action_digest(&action)?,
        created_ms: now,
        expires_ms: now + 300000,
        runtime_image: None,
        temporary_bytes: cell_files::MAX_BYTES,
        desired: Desired::Open,
    };
    delivery.command.sequence =
        NonZeroU64::new(delivery.command.sequence.get() + 1).ok_or("zero sequence")?;
    delivery.command.management.push(intent.clone());
    journal.accept_execution(delivery)?;
    Ok(intent)
}

fn request(intent: &Intent) -> cell_protocol::copy::Request {
    cell_protocol::copy::Request {
        version: cell_protocol::VERSION,
        attempt_id: intent.id.to_string(),
        request_id: intent.request.to_string(),
        action: cell_protocol::copy::Action::Download {
            path: b"/tmp/result".to_vec(),
        },
    }
}

#[test]
fn test_never_launched_grant_is_released_on_recovery_without_creating_execution_files() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) = stopped(&root.path().join("node"), paths())?;
    let intent = grant(&mut journal, &mut delivery)?;
    let runtime = Runtime::start(worker, Default::default())?;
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
    let (worker, mut journal, mut delivery) = stopped(&root.path().join("node"), paths())?;
    let intent = grant(&mut journal, &mut delivery)?;
    journal.start_management(intent.id)?;
    assert!(Runtime::start(worker, Default::default()).is_err());
    assert!(!Coordinator::fact(&journal, &intent)?.terminated());
    assert!(journal.management_busy(intent.instance)?);
    Ok(())
}

#[test]
fn test_execution_artifacts_contradict_a_never_launched_grant_and_keep_the_disk_fenced() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) = stopped(&root.path().join("node"), paths())?;
    let intent = grant(&mut journal, &mut delivery)?;
    fs::create_dir(
        root.path()
            .join("node/attempts")
            .join(intent.id.to_string()),
    )?;
    assert!(Runtime::start(worker, Default::default()).is_err());
    assert!(journal.management_busy(intent.instance)?);
    assert!(!journal.management_started(intent.id)?);
    Ok(())
}

#[test]
fn test_cancelled_body_cannot_activate_a_pending_grant_and_source_close_releases_it() -> Result {
    let root = tempfile::tempdir()?;
    let (worker, mut journal, mut delivery) = stopped(&root.path().join("node"), paths())?;
    let runtime = Runtime::start(worker, Default::default())?;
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

mod native;
