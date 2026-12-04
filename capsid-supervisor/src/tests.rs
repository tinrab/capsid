use std::{fs, os::unix::fs::PermissionsExt};

use capsid_host::{StateLayout, private_directory};
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, Runtime, RuntimeMode, time::UnixMillis,
};
use capsid_store::testing::valid_name;
use capsid_vmm::{Firecracker, RuntimeConfig};

use super::*;
use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_vmm::Purpose;

type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[test]
fn test_cancelled_bootstrap_claims_attempt_without_spawning_vmm() -> Result {
    let temporary = tempfile::tempdir()?;
    let attempt = AttemptId::new();
    let directory = temporary.path().attempt(attempt);
    private_directory(&directory)?;
    let config = SupervisorConfig {
        restricted_context: None,
        restore: None,
        startup_workspaces: Vec::new(),
        private_context: None,
        publisher: None,
        require_existing_disk: false,
        purpose: Purpose::Application,
        network: Default::default(),
        instance: InstanceId::new(),
        attempt,
        spec: InstanceSpec {
            lifetime_ms: None,
            isolation: Default::default(),
            runtime: Runtime::Firecracker,
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            ledgers: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            bundles: Vec::new(),
            template: None,
            egress: Default::default(),
            published_ports: Vec::new(),
            name: valid_name("cancelled"),
            image: capsid_store::testing::image_id('0'),
            argv: vec!["/app/hello".to_owned()],
            environment: Default::default(),
            process: Default::default(),
            resources: Default::default(),
        },
        mode: RuntimeMode::DiagnosticUnjailed,
        runtime: RuntimeConfig::Firecracker(Firecracker {
            firecracker: "/does/not/exist/firecracker".into(),
            jailer: "/does/not/exist/jailer".into(),
        }),
    };
    capsid_host::atomic_json(&directory.supervisor(), &config)?;
    capsid_host::atomic_json(
        &directory.stop(),
        &StopIntent {
            requested_ms: UnixMillis::now().as_ms(),
            grace_ms: 0,
        },
    )?;
    run(temporary.path(), attempt)?;
    let snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
    assert!(matches!(
        snapshot.runtime,
        ProcessState::Exited { code: None }
    ));
    assert_eq!(snapshot.observed, ObservedState::Stopped { outcome: None });
    assert!(run(temporary.path(), attempt).is_err());
    Ok(())
}

#[test]
fn test_shared_directories_are_rejected_without_changing_their_permissions() -> Result {
    let directory = tempfile::tempdir()?;
    let shared = directory.path().join("shared");
    fs::create_dir(&shared)?;
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o755))?;
    assert!(private_directory(&shared).is_err());
    assert_eq!(fs::metadata(shared)?.permissions().mode() & 0o777, 0o755);
    Ok(())
}
