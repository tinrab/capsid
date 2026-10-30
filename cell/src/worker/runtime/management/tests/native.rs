//! Explicit real-KVM exercise; ordinary workspace tests never launch a VM.

use super::{
    AttemptId, CancellationToken, Coordinator, Duration, Instant, Intent, PathBuf, Result, Worker,
    WorkerJournal, host, image, io, management, protocol,
};
use crate::{
    cluster::Role,
    domain::{
        CleanupState, ClusterId, InstanceId, InstanceSpec, ObservedState, OperationKind,
        ProcessIdentity, RequestId,
    },
    execution::Delivery,
    image::PreparedImage,
    node::Capability,
    store::{ControllerStore, StoreError},
    supervisor::{RuntimeMode, Snapshot, SupervisorConfig, VmmState},
    versions,
    worker::{DriverPaths, Runtime},
};
use std::{error::Error, fs, num::NonZeroU64, os::unix::fs::MetadataExt, path::Path, thread};

struct Owned {
    root: PathBuf,
    processes: Vec<ProcessIdentity>,
    checks: Vec<&'static str>,
    success: bool,
}
impl Owned {
    fn record(
        &mut self,
        worker: &Path,
        id: AttemptId,
    ) -> std::result::Result<Snapshot, Box<dyn Error>> {
        let snapshot: Snapshot = host::read_json(
            &worker
                .join("attempts")
                .join(id.to_string())
                .join("status.json"),
        )?;
        self.processes.push(snapshot.supervisor.clone());
        if let VmmState::Running { process } = &snapshot.vmm {
            self.processes.push(process.clone());
        }
        Ok(snapshot)
    }
    fn checked(&mut self, label: &'static str) {
        self.checks.push(label);
        println!("PASS: {label}");
    }
}
impl Drop for Owned {
    fn drop(&mut self) {
        // Inspect actual owned identities even after an assertion or transport failure.
        if let Ok(entries) = fs::read_dir(self.root.join("w/attempts")) {
            for entry in entries.flatten() {
                if let Ok(snapshot) = host::read_json::<Snapshot>(&entry.path().join("status.json"))
                {
                    self.processes.push(snapshot.supervisor);
                    if let VmmState::Running { process } = snapshot.vmm {
                        self.processes.push(process);
                    }
                }
            }
        }
        for process in &self.processes {
            let _ = host::terminate_process(process);
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while self
            .processes
            .iter()
            .any(|process| host::process_is_live(process).unwrap_or(true))
            && Instant::now() < deadline
        {
            thread::sleep(Duration::from_millis(20));
        }
        let ended = self
            .processes
            .iter()
            .all(|process| matches!(host::process_is_live(process), Ok(false)));
        let removed = self.success && ended && fs::remove_dir_all(&self.root).is_ok();
        let report = serde_json::json!({"result":if self.success && removed {"pass"}else{"failed"},"checks":self.checks,
            "state_root":self.root,"state_removed":removed,"processes":self.processes,"all_owned_processes_ended":ended,
            "cell_sha256":std::env::var_os("CELL_NATIVE_CELL").and_then(|path|image::checksum(Path::new(&path)).ok()),
            "state_versions":{"controller":versions::STATE,"worker":versions::STATE},
            "scope":"one Linux kernel; actual worker runtime, management guests and staged transfer; no controller-worker HTTP copy endpoint"});
        if let Some(path) = std::env::var_os("CELL_MANAGEMENT_NATIVE_REPORT") {
            let _ = host::atomic_json(Path::new(&path), &report);
        }
        if !removed {
            eprintln!(
                "native management evidence retained: {}",
                self.root.display()
            );
        }
    }
}

fn wait(mut condition: impl FnMut() -> bool) -> Result {
    let deadline = Instant::now() + Duration::from_secs(45);
    while !condition() {
        if Instant::now() >= deadline {
            return Err("native management condition timed out".into());
        }
        thread::sleep(Duration::from_millis(30));
    }
    Ok(())
}

fn sync(
    source: &mut ControllerStore,
    journal: &mut WorkerJournal,
    delivery: &mut Delivery,
) -> Result {
    for _ in 0..32 {
        if let Some(command) =
            source.worker_command(delivery.node, journal.execution_receipt()?.as_ref())?
        {
            delivery.command = command;
            journal.accept_execution(delivery)?;
            continue;
        }
        let observations = journal.execution_observations()?;
        if observations.is_empty() {
            return Ok(());
        }
        for observation in observations {
            source.worker_observation(delivery.node, &observation)?;
            journal.acknowledge_execution(
                observation.instance.id,
                observation.instance.attempt,
                observation.sequence,
            )?;
        }
    }
    Err("command/observation synchronization did not converge".into())
}

fn install(root: &Path, prepared: &PreparedImage) -> std::result::Result<String, Box<dyn Error>> {
    let manifest = prepared.transfer_manifest()?;
    let id = image::content_id(&manifest);
    let directory = root.join("images").join(&id);
    fs::create_dir_all(&directory)?;
    for artifact in [&prepared.kernel, &prepared.runtime, &prepared.application] {
        let target = directory.join(artifact.sha256());
        if !target.exists() {
            link_or_copy(artifact.path(), &target)?;
        }
    }
    fs::write(directory.join("prepared.json"), manifest)?;
    Ok(id)
}

fn variant(
    root: &Path,
    original: &PreparedImage,
    assets: &Path,
) -> std::result::Result<String, Box<dyn Error>> {
    let bundle: serde_json::Value = host::read_json(assets)?;
    let mut manifest: serde_json::Value = serde_json::from_slice(&original.transfer_manifest()?)?;
    let directory = root.join("variant-input");
    fs::create_dir(&directory)?;
    for (field, artifact) in [("kernel", "vmlinux"), ("runtime", "runtime.ext4")] {
        let asset = &bundle["artifacts"][artifact];
        let name = asset["path"]
            .as_str()
            .ok_or("missing packaged asset path")?;
        let source = assets.parent().ok_or("no assets directory")?.join(name);
        let digest = asset["sha256"].as_str().ok_or("missing asset digest")?;
        link_or_copy(&source, &directory.join(digest))?;
        manifest[field] =
            serde_json::json!({"path":digest,"sha256":digest,"size_bytes":asset["size_bytes"]});
    }
    link_or_copy(
        original.application.path(),
        &directory.join(original.application.sha256()),
    )?;
    fs::write(
        directory.join("prepared.json"),
        serde_json::to_vec(&manifest)?,
    )?;
    install(
        root,
        &PreparedImage::load(&directory.join("prepared.json"))?,
    )
}

fn link_or_copy(source: &Path, target: &Path) -> io::Result<()> {
    match fs::hard_link(source, target) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {
            fs::copy(source, target).map(|_| ())
        }
        Err(error) => Err(error),
    }
}

fn begin(
    source: &mut ControllerStore,
    journal: &mut WorkerJournal,
    delivery: &mut Delivery,
    runtime: &Runtime,
    image: &str,
    action: cell_protocol::copy::Action,
) -> std::result::Result<Intent, Box<dyn Error>> {
    let parent = source.get("managed")?;
    let mut report = runtime.inspect()?;
    // This fixture drives the unfinished source adapter through the internal API.
    // Production agents continue omitting this capability.
    report.capabilities.insert(Capability::Management);
    let request = protocol::Request {
        instance: parent.id,
        expected_attempt: parent.attempt,
        request: RequestId::new(),
        action,
        runtime_image: Some(image.into()),
        temporary_bytes: cell_files::MAX_BYTES + 160 * 1024 * 1024,
        now_ms: host::unix_millis()?,
    };
    let lease = source.begin_management(&request, &report)?;
    sync(source, journal, delivery)?;
    Ok(lease.intent)
}

fn running(journal: &WorkerJournal, id: InstanceId) -> bool {
    journal
        .execution_instance(id)
        .is_ok_and(|instance| matches!(instance.observed, ObservedState::Running { .. }))
}

#[test]
#[ignore = "requires KVM, CELL_NATIVE_CELL, CELL_NATIVE_ASSETS, and native VMM binaries"]
fn actual_worker_helper_transfer_recovery_cancellation_and_collection() -> Result {
    let root = tempfile::Builder::new()
        .prefix("cell-management-native-")
        .tempdir_in("/var/tmp")?
        .keep();
    let mut owned = Owned {
        root: root.clone(),
        processes: Vec::new(),
        checks: Vec::new(),
        success: false,
    };
    let worker_root = root.join("w");
    crate::supervisor::private_directory(&worker_root)?;
    let cell =
        PathBuf::from(std::env::var_os("CELL_NATIVE_CELL").ok_or("CELL_NATIVE_CELL is required")?);
    let assets = PathBuf::from(
        std::env::var_os("CELL_NATIVE_ASSETS").ok_or("CELL_NATIVE_ASSETS is required")?,
    );
    let find = |name: &str| {
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
            .map(|dir| dir.join(name))
            .find(|path| path.is_file())
            .ok_or("native VMM binary missing")
    };
    let paths = DriverPaths {
        cell: fs::canonicalize(cell)?,
        firecracker: find("firecracker")?,
        jailer: find("jailer")?,
    };
    drop(Worker::open(
        worker_root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        paths.clone(),
    )?);
    let original = PreparedImage::load(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../fixtures/hello/prepared.json"),
    )?;
    let image = install(&worker_root, &original)?;
    let management_image = variant(&worker_root, &original, &assets)?;
    let mut source = ControllerStore::open(&root.join("source.db"))?;
    let mut journal = WorkerJournal::open(&worker_root.join("worker.db"))?;
    let node = journal.node_id()?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &"c".repeat(64), Role::Worker)?;
    let (agent, _) = journal.begin_agent()?;
    journal.accept_controller_epoch(NonZeroU64::MIN)?;
    let spec: InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":"managed","image":image,
        "argv":["/bin/busybox","sh","-c","echo launch >> /tmp/launches; exec /bin/busybox sleep 3600"],"env":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":64}}),
    )?;
    let parent = source
        .create_on(RequestId::new(), spec, Some(node))?
        .instance;
    let command = source
        .worker_command(node, None)?
        .ok_or("no initial command")?;
    let mut delivery = Delivery {
        cluster,
        node,
        agent,
        controller_epoch: NonZeroU64::MIN,
        command,
    };
    journal.accept_execution(&delivery)?;
    let mut runtime = Runtime::start(
        Worker::open(
            worker_root.clone(),
            RuntimeMode::DiagnosticUnjailed,
            paths.clone(),
        )?,
        Default::default(),
    )?;
    wait(|| running(&journal, parent.id))?;
    owned.record(&worker_root, parent.attempt)?;
    let app_config: SupervisorConfig = host::read_json(
        &worker_root
            .join("attempts")
            .join(parent.attempt.to_string())
            .join("supervisor.json"),
    )?;
    let app_socket = crate::supervisor::vm_root(&worker_root, &app_config).join("vsock.sock");
    // A spawned shell is running before it necessarily writes its first file.
    let request_id = RequestId::new().to_string();
    let mut first=host::guest_request(&app_socket,parent.attempt,&request_id,cell_protocol::GuestAction::Exec {
        argv:vec!["/bin/busybox".into(),"sh".into(),"-c".into(),"while ! test -s /tmp/launches; do /bin/busybox sleep 0.02; done; /bin/busybox cat /tmp/launches".into()],overrides:Default::default()})?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(
        first,
        cell_protocol::GuestResult::Exec {
            state: cell_protocol::ExecState::Running
        }
    ) {
        assert!(
            Instant::now() < deadline,
            "initial application marker timed out"
        );
        thread::sleep(Duration::from_millis(30));
        first = host::guest_request(
            &app_socket,
            parent.attempt,
            "first-marker-status",
            cell_protocol::GuestAction::ExecStatus {
                exec_id: request_id.clone(),
            },
        )?;
    }
    assert!(
        matches!(first,cell_protocol::GuestResult::Exec{state:cell_protocol::ExecState::Exited{stdout,..}} if stdout==b"launch\n")
    );
    sync(&mut source, &mut journal, &mut delivery)?;
    source.request(parent.id, RequestId::new(), OperationKind::Stop)?;
    sync(&mut source, &mut journal, &mut delivery)?;
    wait(|| {
        journal
            .get(parent.attempt)
            .is_ok_and(|proof| proof.is_some_and(|proof| proof.cleanup != CleanupState::Pending))
    })?;
    sync(&mut source, &mut journal, &mut delivery)?;
    let stopped = source.get("managed")?;
    let private = worker_root
        .join("instances")
        .join(parent.id.to_string())
        .join("private.ext4");
    let inode = fs::metadata(&private)?.ino();

    fs::write(root.join("payload"), b"worker management payload\0\xff")?;
    let input = cell_files::Snapshot::capture(&cell_files::Root::open(&root)?, b"/payload", &root)?;
    let action = cell_protocol::copy::Action::Upload {
        path: b"/tmp/copied".to_vec(),
        identity: input.tree().identity()?,
    };
    let intent = begin(
        &mut source,
        &mut journal,
        &mut delivery,
        &runtime,
        &management_image,
        action.clone(),
    )?;
    let request = cell_protocol::copy::Request {
        version: 1,
        attempt_id: intent.id.to_string(),
        request_id: intent.request.to_string(),
        action,
    };
    let cancel = CancellationToken::new();
    let session = runtime
        .management()
        .acquire(intent.id, request.clone(), cancel.clone())?;
    let socket = session.ready()?;
    owned.record(&worker_root, intent.id)?;
    assert!(matches!(
        host::guest_request(
            &socket,
            intent.id,
            "forbidden",
            cell_protocol::GuestAction::Exec {
                argv: vec!["/bin/echo".into(), "forbidden".into()],
                overrides: Default::default()
            }
        )?,
        cell_protocol::GuestResult::Error { .. }
    ));
    owned
        .checked("authorized_worker_helper_boots_with_current_assets_and_rejects_application_exec");
    let async_runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let _cancel_on_abort = cancel.clone().drop_guard();
    let (wire, client) = tokio::io::duplex(8192);
    let staging = worker_root.join("management").join(intent.id.to_string());
    let transferring = async_runtime.spawn_blocking(move || {
        management::transfer::run(wire, staging, request, &session, cancel)
    });
    let receiving =
        async_runtime.spawn_blocking(move || -> io::Result<cell_protocol::copy::Receipt> {
            let mut client = tokio_util::io::SyncIoBridge::new(client);
            input.send(&mut client)?;
            let reply: cell_protocol::copy::Response = cell_protocol::read_frame(&mut client)?;
            let cell_protocol::copy::Response::Complete { receipt } = reply else {
                return Err(io::Error::other(format!("copy failed: {reply:?}")));
            };
            cell_protocol::write_frame(
                &mut client,
                &cell_protocol::copy::Ack {
                    request_id: receipt.request_id.clone(),
                },
            )?;
            Ok(receipt)
        });
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.terminated()))?;
    assert!(
        !receiving.is_finished(),
        "success preceded controller acknowledgement"
    );
    assert!(matches!(
        source.request(parent.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Busy(_))
    ));
    assert_eq!(source.get("managed")?.attempt, stopped.attempt);
    sync(&mut source, &mut journal, &mut delivery)?;
    let receipt = async_runtime.block_on(receiving)??;
    async_runtime.block_on(transferring)??;
    let cell_protocol::copy::Action::Upload { identity, .. } =
        source.management_lease(intent.id)?.action
    else {
        return Err("upload grant lost its action".into());
    };
    assert_eq!(receipt.identity, identity);
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.released()))?;
    sync(&mut source, &mut journal, &mut delivery)?;
    assert_eq!(fs::metadata(&private)?.ino(), inode);
    owned.checked(
        "staged_upload_waits_for_actual_termination_and_exact_controller_ack_before_success",
    );

    source.request(parent.id, RequestId::new(), OperationKind::Start)?;
    sync(&mut source, &mut journal, &mut delivery)?;
    let restarted = source.get("managed")?;
    wait(|| running(&journal, parent.id))?;
    owned.record(&worker_root, restarted.attempt)?;
    let config: SupervisorConfig = host::read_json(
        &worker_root
            .join("attempts")
            .join(restarted.attempt.to_string())
            .join("supervisor.json"),
    )?;
    let socket = crate::supervisor::vm_root(&worker_root, &config).join("vsock.sock");
    let mut result = host::guest_request(
        &crate::supervisor::vm_root(&worker_root, &config).join("vsock.sock"),
        restarted.attempt,
        "verify",
        cell_protocol::GuestAction::Exec {
            argv: vec![
                "/bin/busybox".into(),
                "sh".into(),
                "-c".into(),
                "while [ \"$(/bin/busybox wc -l < /tmp/launches)\" -lt 2 ]; do /bin/busybox sleep 0.02; done; /bin/busybox cat /tmp/copied; /bin/busybox wc -l < /tmp/launches".into(),
            ],
            overrides: Default::default(),
        },
    )?;
    let deadline = Instant::now() + Duration::from_secs(5);
    while matches!(
        result,
        cell_protocol::GuestResult::Exec {
            state: cell_protocol::ExecState::Running
        }
    ) {
        assert!(Instant::now() < deadline, "verification exec timed out");
        thread::sleep(Duration::from_millis(30));
        result = host::guest_request(
            &socket,
            restarted.attempt,
            "verify-status",
            cell_protocol::GuestAction::ExecStatus {
                exec_id: "verify".into(),
            },
        )?;
    }
    let cell_protocol::GuestResult::Exec {
        state:
            cell_protocol::ExecState::Exited {
                stdout,
                stderr,
                outcome,
                ..
            },
    } = result
    else {
        return Err("verification exec failed".into());
    };
    assert_eq!(
        outcome,
        cell_protocol::ExitOutcome::Code(0),
        "verification stderr: {stderr:?}"
    );
    assert!(stdout.starts_with(b"worker management payload\0\xff"));
    assert!(
        stdout.ends_with(b"2\n"),
        "entrypoint counter stdout: {stdout:?}; stderr: {stderr:?}"
    );
    owned.checked(
        "application_restart_retains_uploaded_bytes_and_management_does_not_run_its_entrypoint",
    );
    source.request(parent.id, RequestId::new(), OperationKind::Stop)?;
    sync(&mut source, &mut journal, &mut delivery)?;
    wait(|| {
        journal
            .get(restarted.attempt)
            .is_ok_and(|proof| proof.is_some_and(|proof| proof.cleanup != CleanupState::Pending))
    })?;
    sync(&mut source, &mut journal, &mut delivery)?;

    let intent = begin(
        &mut source,
        &mut journal,
        &mut delivery,
        &runtime,
        &management_image,
        cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    )?;
    let request = cell_protocol::copy::Request {
        version: 1,
        attempt_id: intent.id.to_string(),
        request_id: intent.request.to_string(),
        action: cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    };
    let session = runtime
        .management()
        .acquire(intent.id, request, CancellationToken::new())?;
    session.ready()?;
    let snapshot = owned.record(&worker_root, intent.id)?;
    runtime.crash();
    let VmmState::Running { process } = &snapshot.vmm else {
        return Err("helper did not run".into());
    };
    assert!(host::process_is_live(process)?);
    let job = worker_root.join("management").join(intent.id.to_string());
    let saved = root.join("saved-job");
    fs::rename(&job, &saved)?;
    assert!(
        Runtime::start(
            Worker::open(
                worker_root.clone(),
                RuntimeMode::DiagnosticUnjailed,
                paths.clone()
            )?,
            Default::default(),
        )
        .is_err()
    );
    assert!(host::process_is_live(process)?);
    assert!(journal.management_busy(parent.id)?);
    fs::rename(saved, &job)?;
    drop(session);
    runtime = Runtime::start(
        Worker::open(
            worker_root.clone(),
            RuntimeMode::DiagnosticUnjailed,
            paths.clone(),
        )?,
        Default::default(),
    )?;
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.released()))?;
    assert!(!host::process_is_live(process)?);
    sync(&mut source, &mut journal, &mut delivery)?;
    owned.checked("worker_restart_refuses_missing_launched_metadata_then_recovers_and_terminates_the_original_helper");

    let intent = begin(
        &mut source,
        &mut journal,
        &mut delivery,
        &runtime,
        &management_image,
        cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    )?;
    let cancel = CancellationToken::new();
    let request = cell_protocol::copy::Request {
        version: 1,
        attempt_id: intent.id.to_string(),
        request_id: intent.request.to_string(),
        action: cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    };
    let session = runtime
        .management()
        .acquire(intent.id, request, cancel.clone())?;
    session.ready()?;
    let snapshot = owned.record(&worker_root, intent.id)?;
    let obstruction = worker_root
        .join("jails/firecracker")
        .join(intent.id.to_string());
    fs::create_dir_all(obstruction.parent().ok_or("no jail parent")?)?;
    fs::write(&obstruction, b"block collection")?;
    cancel.cancel();
    let VmmState::Running { process } = &snapshot.vmm else {
        return Err("helper did not run".into());
    };
    wait(|| matches!(host::process_is_live(process), Ok(false)))?;
    assert!(!Coordinator::fact(&journal, &intent)?.terminated());
    assert!(runtime.inspect().is_ok());
    fs::remove_file(obstruction)?;
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.terminated()))?;
    assert!(
        job.parent()
            .ok_or("no management parent")?
            .join(intent.id.to_string())
            .exists()
    );
    assert!(
        !Coordinator::fact(&journal, &intent)?.released(),
        "scratch was collected while body ownership remained live"
    );
    drop(session);
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.released()))?;
    sync(&mut source, &mut journal, &mut delivery)?;
    owned.checked("cancellation_stops_the_vm_while_cleanup_obstruction_and_live_body_keep_ownership_and_scratch_fenced");
    assert_eq!(source.get("managed")?.attempt, restarted.attempt);
    assert_eq!(fs::metadata(&private)?.ino(), inode);
    let intent = begin(
        &mut source,
        &mut journal,
        &mut delivery,
        &runtime,
        &management_image,
        cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    )?;
    let cancel = CancellationToken::new();
    let request = cell_protocol::copy::Request {
        version: 1,
        attempt_id: intent.id.to_string(),
        request_id: intent.request.to_string(),
        action: cell_protocol::copy::Action::Download {
            path: b"/tmp/copied".to_vec(),
        },
    };
    let session = runtime
        .management()
        .acquire(intent.id, request, cancel.clone())?;
    session.ready()?;
    let snapshot = owned.record(&worker_root, intent.id)?;
    drop(runtime);
    assert!(cancel.is_cancelled());
    let VmmState::Running { process } = &snapshot.vmm else {
        return Err("helper did not run".into());
    };
    assert!(!host::process_is_live(process)?);
    assert!(Coordinator::fact(&journal, &intent)?.terminated());
    drop(session);
    runtime = Runtime::start(
        Worker::open(worker_root.clone(), RuntimeMode::DiagnosticUnjailed, paths)?,
        Default::default(),
    )?;
    wait(|| Coordinator::fact(&journal, &intent).is_ok_and(|fact| fact.released()))?;
    sync(&mut source, &mut journal, &mut delivery)?;
    owned.checked(
        "graceful_worker_shutdown_cancels_body_ownership_and_terminates_helpers_before_exiting",
    );
    drop(runtime);
    owned.success = true;
    Ok(())
}
