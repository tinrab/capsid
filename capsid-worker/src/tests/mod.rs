mod admission;
mod reconcile;
mod retention;
mod remote_history;

use std::{num::NonZeroU64, process::Command, slice, thread, time::Duration};

use capsid_host::StateLayout;
use capsid_model::{
    Category, DesiredState, EgressPolicy, InstanceId, InstanceSpec, JobGroupId, NetworkId,
    ObservedState, OperationKind, OperationState, ProcessIdentity, RequestId, Resources,
    Runtime as InstanceRuntime, SecretReference, StartupStage,
    job::Outcome,
    private_network::Attachment,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_store::{NewInstance, testing::valid_name};
use capsid_placement::reservation::Reservations;

use capsid_host::host_memory;
use super::{admission::reserved_memory_mib, *};
type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;
use capsid_artifact::image;
use capsid_attempt::{ProcessState, Snapshot};

struct TestProcess(Child);

impl Drop for TestProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn uncreated_attempt(
    egress: EgressPolicy,
) -> Result<(tempfile::TempDir, Worker, Instance, Snapshot)> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    let worker = crate::testing::worker(&root)?;
    let mut store =
        ControllerStore::open(&capsid_authority::Authority::isolated(&root.controller_db())?)?;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            InstanceSpec {
                lifetime_ms: None,
                isolation: Default::default(),
                runtime: InstanceRuntime::Firecracker,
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
                egress,
                published_ports: Vec::new(),
                name: valid_name("pre-spawn"),
                image: capsid_store::testing::image_id('0'),
                argv: vec!["/app".into()],
                environment: Default::default(),
                process: Default::default(),
                resources: Default::default(),
            },
        ))?
        .instance;
    let directory = root.attempt(instance.attempt);
    capsid_host::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "supervisor was requested")?;
    let snapshot = Snapshot {
        schema_version: versions::STATE_RECORD,
        attempt: instance.attempt,
        host_boot_id: worker.boot.clone(),
        supervisor: ProcessIdentity {
            pid: std::process::id(),
            start_ticks: 0,
        },
        runtime: ProcessState::NotStarted,
        disk_claims: capsid_attempt::DiskClaimState::Unclaimed,
        observed: ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
    };
    Ok((temporary, worker, instance, snapshot))
}
