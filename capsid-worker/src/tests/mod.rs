mod admission;
mod reconcile;
mod remote_history;
mod retention;

use std::{
    path::Path,
    process::{self, Command},
    slice, thread,
    time::Duration,
};

use capsid_artifact::image;
use capsid_attempt::{ProcessState, Snapshot};
use capsid_authority::Authority;
use capsid_core::{Category, files, procfs::meminfo, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, EgressPolicy, Instance, InstanceId, InstanceSpec, JobGroupId, NetworkId,
    ObservedState, OperationKind, OperationState, PendingReason, ProcessIdentity, RequestId,
    Resources, Runtime as InstanceRuntime, StartupStage,
    job::Outcome,
    private_network::Attachment,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::reservation::Reservations;
use capsid_store::{
    NewInstance,
    testing::{image_id, valid_name},
};

use super::*;

pub(crate) fn open_store(path: &Path) -> capsid_database::Result<ControllerStore> {
    ControllerStore::open(&Authority::isolated(path)?)
}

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
    let root = StateRoot::new(temporary.path().join("owned"));
    let worker = testing::worker(&root)?;
    let mut store = open_store(&root.controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            InstanceSpec {
                lifetime_ms: None,
                isolation: Default::default(),
                runtime: InstanceRuntime::Firecracker,
                workspaces: Vec::new(),
                private_network: None,
                secrets: Default::default(),
                ledgers: Default::default(),
                children: None,
                restart: Default::default(),
                auto_remove: false,
                mounts: Vec::new(),
                bundles: Vec::new(),
                egress,
                published_ports: Vec::new(),
                exposed_ports: Vec::new(),
                script_host: false,
                events: Default::default(),
                name: valid_name("pre-spawn"),
                image: image_id('0'),
                argv: vec!["/app".into()],
                environment: Default::default(),
                process: Default::default(),
                resources: Default::default(),
                identity: Default::default(),
                placement: Default::default(),
                priority: Default::default(),
                preemptible: false,
            },
        ))?
        .instance;
    let directory = root.attempt(instance.attempt);
    files::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "supervisor was requested")?;
    let snapshot = Snapshot {
        schema_version: versions::STATE_RECORD,
        attempt: instance.attempt,
        host_boot_id: worker.boot.clone(),
        supervisor: ProcessIdentity {
            pid: process::id(),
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
