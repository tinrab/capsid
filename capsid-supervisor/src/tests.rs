use capsid_attempt::{ProcessState, Snapshot, StopIntent, SupervisorConfig};
use capsid_core::{files::private_directory, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, ObservedState, ProjectId, Runtime, RuntimeMode, Standby,
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;
use capsid_runtime::{
    Purpose, RuntimeConfig,
    firecracker::{Firecracker, Guest, GuestBundle},
};
use capsid_store::testing::{image_id, valid_name};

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
        spec: InstanceSpec {
            datasets: Vec::new(),
            tags: Default::default(),
            image_mib: 0,
            lifetime_ms: None,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            runtime: Runtime::Firecracker,
            workspaces: Vec::new(),
            private_network: None,
            secrets: Default::default(),
            ledgers: Default::default(),
            buckets: Default::default(),
            kms: Default::default(),
            ca: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            bundles: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            events: Default::default(),
            functions: Default::default(),
            durables: Default::default(),
            name: valid_name("cancelled"),
            image: image_id('0'),
            argv: vec!["/app/hello".to_owned()],
            environment: Default::default(),
            process: Default::default(),
            resources: Default::default(),
            identity: Default::default(),
            placement: Default::default(),
            priority: Default::default(),
            preemptible: false,
        },
        lifetime_ends: None,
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
    let snapshot: Snapshot = capsid_host::read_json(&directory.status())?;
    assert!(matches!(
        snapshot.runtime,
        ProcessState::Exited { code: None }
    ));
    assert_eq!(snapshot.observed, ObservedState::Stopped { outcome: None });
    assert!(run(&state, attempt).is_err());
    Ok(())
}
