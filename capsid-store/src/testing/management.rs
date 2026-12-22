use std::collections::BTreeSet;

use capsid_authority::Authority;
use capsid_core::{testing::Result, units::GIB};
use capsid_host::StateRoot;
use capsid_model::{
    InstanceSpec, ObservedState, OperationKind, RequestId, Runtime, RuntimeMode, Valid,
    execution::{Command, Delivery},
    management as protocol,
    time::{BootId, UnixMillis},
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::node::{Capability, Capacity, Report, Scheduling};
use capsid_protocol::copy;
use capsid_worker_journal::WorkerJournal;

use crate::{
    ControllerStore, ManagementLease,
    testing::{accept_execution, enrolled_journal, new_instance, small_spec},
};

// When the fixture's copies are asked for.
pub const NOW: UnixMillis = UnixMillis::from_ms(1000);

pub struct Fixture {
    pub root: tempfile::TempDir,

    pub source: ControllerStore,

    pub worker: WorkerJournal,

    pub delivery: Delivery,

    pub report: Report,
}

impl Fixture {
    pub fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let mut source = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
        let (mut worker, session) = enrolled_journal(&state.worker_db())?;
        let node = session.node;
        let spec = InstanceSpec {
            argv: vec!["/bin/application".to_owned()],
            ..small_spec("managed")
        };
        let parent = source
            .create_instance(new_instance(RequestId::new(), spec).on(node))?
            .instance;
        source.request_operation(
            parent.id,
            RequestId::new(),
            OperationKind::Stop,
            UnixMillis::now(),
        )?;
        let command = source
            .worker_command(node, None)?
            .ok_or("no stopped command")?;
        let delivery = Delivery { session, command };
        accept_execution(&mut worker, &delivery)?;
        source.worker_command(node, worker.get_execution_receipt()?.as_ref())?;
        worker.put_attempt(
            &WorkerRecord {
                instance: parent.id,
                attempt: parent.attempt,
                host_boot_id: BootId::new(),
                supervisor: None,
                observed: ObservedState::Stopped {
                    outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
                },
                cleanup: CleanupState::TerminationConfirmed,
            },
            UnixMillis::now(),
        )?;
        worker.observe_execution(
            parent.id,
            parent.attempt,
            ObservedState::Stopped {
                outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
            },
        )?;
        let report = Report {
            restore: None,
            peer_network: None,
            edge: None,
            edge_tls: None,
            edge_addresses: None,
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
            boot_id: BootId::new(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            settled_at: Default::default(),
            scheduling: Some(Scheduling {
                labels: Default::default(),
                taints: Default::default(),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
                gpu_headroom_percent: 0,
            }),
            capacity: Capacity {
                storage_total_bytes: 8 * GIB,
                logical_cpus: 1,
                vcpus: 1,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_available_bytes: 8 * GIB,
                checkpoint_total_bytes: 1 << 40,
                checkpoint_free_bytes: 1 << 40,
                gpus: Vec::new(),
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

    pub fn request(&self) -> Result<Valid<protocol::Request>> {
        Ok(Valid::create(protocol::Request {
            instance: self.delivery.command.instance.id,
            expected_attempt: self.delivery.command.instance.attempt,
            request_id: RequestId::new(),
            action: copy::Action::Upload {
                path: "/data/result".into(),
                identity: capsid_protocol::ContentDigest::of(b"b"),
                durable: true,
            },
        })?)
    }

    pub fn deliver(&mut self) -> Result<Command> {
        let command = self
            .source
            .worker_command(
                self.report.id,
                self.worker.get_execution_receipt()?.as_ref(),
            )?
            .ok_or("no new command")?;
        self.delivery.command = command.clone();
        accept_execution(&mut self.worker, &self.delivery)?;
        self.source.worker_command(
            self.report.id,
            self.worker.get_execution_receipt()?.as_ref(),
        )?;
        Ok(command)
    }

    pub fn send_observation(&mut self) -> Result {
        for observation in self.worker.list_execution_observations()? {
            self.source
                .worker_observation(self.report.id, &observation, UnixMillis::from_ms(1))?;
            self.worker.acknowledge_execution(
                observation.instance.id,
                observation.instance.attempt,
                observation.sequence,
            )?;
        }
        Ok(())
    }

    pub fn grant(&mut self) -> Result<(Valid<protocol::Request>, ManagementLease)> {
        let request = self.request()?;
        let lease = self.source.begin_management(&request, &self.report, NOW)?;
        self.deliver()?;
        self.send_observation()?;
        Ok((request, lease))
    }
}
