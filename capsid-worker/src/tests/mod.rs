mod admission;
mod history;
mod reconcile;
mod sleeping_ports;

use std::{
    process::{self, Command},
    slice, thread,
    time::Duration,
};

use capsid_artifact::image;
use capsid_attempt::{ProcessState, Snapshot};
use capsid_core::{Category, files, procfs::meminfo, testing::Result};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{
    DesiredState, EgressPolicy, Instance, InstanceId, InstanceSpec, JobGroupId, NetworkId,
    ObservedState, OperationKind, PendingReason, ProcessIdentity, RequestId, Resources,
    Runtime as InstanceRuntime, Standby, StartupStage,
    cluster::WorkerSession,
    execution::Delivery,
    private_network::Attachment,
    time::UnixMillis,
    versions,
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::reservation::Reservations;
use capsid_store::{
    ControllerStore, NewInstance,
    testing::{enrolled_journal, image_id, store, valid_name},
};

use super::*;

// The controller that the worker under test is enrolled with.
struct Controller {
    store: ControllerStore,

    session: WorkerSession,
}

impl Controller {
    fn enroll(worker: &Worker) -> Result<Self> {
        let (_, session) = enrolled_journal(&worker.root.worker_db())?;
        Ok(Self {
            store: store()?,
            session,
        })
    }

    fn create(&mut self, worker: &mut Worker, spec: InstanceSpec) -> Result<Instance> {
        let request =
            NewInstance::new(RequestId::new(), spec, UnixMillis::now()).on(self.session.node);
        let instance = self.store.create_instance(request)?.instance;
        self.deliver(worker)?;
        Ok(worker.journal.find_execution_instance(instance.id)?)
    }

    fn request(&mut self, worker: &mut Worker, id: InstanceId, kind: OperationKind) -> Result {
        self.deliver(worker)?;
        self.store
            .request_operation(id, RequestId::new(), kind, UnixMillis::now())?;
        self.deliver(worker)
    }

    // Exchanges commands and observations until neither side has any.
    fn deliver(&mut self, worker: &mut Worker) -> Result {
        let journal = &mut worker.journal;
        for _ in 0..32 {
            let command = self
                .store
                .worker_command(self.session.node, journal.get_execution_receipt()?.as_ref())?;
            let observed = journal.list_execution_observations()?.into_iter().next();
            if command.is_none() && observed.is_none() {
                return Ok(());
            }

            if let Some(observation) = observed {
                self.store.worker_observation(
                    self.session.node,
                    &observation,
                    UnixMillis::from_ms(1),
                )?;
                journal.acknowledge_execution(
                    observation.instance.id,
                    observation.instance.attempt,
                    observation.sequence,
                )?;
            }

            if let Some(command) = command {
                journal.accept_execution(&Delivery {
                    session: self.session,
                    command,
                })?;
            }
        }
        Err("command/observation loop did not converge".into())
    }
}

fn observed(worker: &Worker, id: InstanceId) -> Result<ObservedState> {
    Ok(worker.journal.find_execution_instance(id)?.observed)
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
) -> Result<(tempfile::TempDir, Worker, Controller, Instance, Snapshot)> {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("owned"));
    let mut worker = testing::worker(&root)?;
    let mut controller = Controller::enroll(&worker)?;
    let instance = controller.create(
        &mut worker,
        InstanceSpec {
            datasets: Vec::new(),
            tags: Default::default(),
            image_mib: 0,
            lifetime_ms: None,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            runtime: InstanceRuntime::Firecracker,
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
            egress,
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            events: Default::default(),
            functions: Default::default(),
            durables: Default::default(),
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
    )?;
    let directory = root.attempt(instance.attempt);
    files::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "supervisor was requested")?;
    let snapshot = Snapshot {
        schema_version: versions::STATE_RECORD,
        attempt: instance.attempt,
        supervisor: ProcessOnBoot {
            process: ProcessIdentity {
                pid: process::id(),
                start_ticks: 0,
            },
            boot: worker.boot,
        },
        runtime: ProcessState::NotStarted,
        disk_claims: capsid_attempt::DiskClaimState::Unclaimed,
        observed: ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
    };
    Ok((temporary, worker, controller, instance, snapshot))
}
