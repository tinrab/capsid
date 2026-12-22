use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_core::{files::private_directory, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, ObservedState, ProjectId, RuntimeMode, time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::{
    Purpose, RuntimeConfig,
    firecracker::{Firecracker, Guest, GuestBundle},
};
use capsid_store::testing::spec;

use crate::run;

#[test]
fn test_cancelled_bootstrap_claims_attempt_without_spawning_vmm() -> Result {
    let temporary = tempfile::tempdir()?;
    let state = StateRoot::new(temporary.path());
    let attempt = AttemptId::new();
    let directory = state.attempt(attempt);
    private_directory(&directory)?;
    let config = SupervisorConfig {
        gpus: None,
        restricted_context: None,
        restore: None,
        startup_workspaces: Vec::new(),
        private_context: None,
        publisher: None,
        require_existing_disk: false,
        purpose: Purpose::Application,
        network: Default::default(),
        network_mib: 8,
        project: ProjectId::DEFAULT,
        instance: InstanceId::new(),
        attempt,
        spec: spec("cancelled"),
        lifetime_ends_at: None,
        mode: RuntimeMode::Confined,
        runtime: RuntimeConfig::Firecracker(Firecracker {
            firecracker: "/does/not/exist/firecracker".into(),
            jailer: None,
            guest: Guest::new(GuestBundle {
                kernel: ContentDigest::of(b"kernel"),
                runtime: ContentDigest::of(b"runtime"),
            }),
        }),
    };
    capsid_host::atomic_json(&directory.supervisor(), &config)?;
    capsid_host::atomic_json(
        &directory.stop(),
        &StopIntent {
            requested_at: UnixMillis::now(),
            grace_ms: 0,
        },
    )?;
    run(&state, attempt)?;
    let snapshot = Snapshot::load(&state, attempt)?.ok_or("no snapshot")?;
    assert!(matches!(
        snapshot.runtime,
        ProcessState::Exited { code: None }
    ));
    assert_eq!(snapshot.observed, ObservedState::Stopped { outcome: None });
    assert!(run(&state, attempt).is_err());
    Ok(())
}
