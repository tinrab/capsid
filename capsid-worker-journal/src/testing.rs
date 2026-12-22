use std::{
    fs,
    num::NonZeroU64,
    path::{Path, PathBuf},
};

use capsid_core::testing::Result;
use capsid_model::{
    Attempt, AttemptId, ClusterId, DesiredState, Instance, InstanceId, InstanceSpec, Name,
    ObservedState, OperationId, ProjectId, Resources, Runtime, Standby, StartupStage,
    cluster::{Role, WorkerSession},
    execution::{Command, Delivery},
    project::DEFAULT_NETWORK_MIB,
    restart::Control,
    standby::Saves,
    versions,
};
use capsid_protocol::ContentDigest;

use crate::WorkerJournal;

pub(crate) fn spec(name: &str) -> Result<InstanceSpec> {
    Ok(InstanceSpec {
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
        name: Name::create(name.to_owned())?,
        image: ContentDigest::from_hex(&"a".repeat(64))?,
        argv: vec!["/bin/true".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Resources {
            vcpus: 1,
            memory_mib: 128,
            writable_mib: 32,
            gpu: None,
            shm_mib: None,
        },
        identity: Default::default(),
        placement: Default::default(),
        priority: Default::default(),
        preemptible: false,
        datasets: Vec::new(),
        tags: Default::default(),
    })
}

// Opens the worker journal at `path` as a worker enrolled in a new cluster
// that has accepted the first controller epoch, and returns its session.
pub(crate) fn enrolled_journal(path: &Path) -> Result<(WorkerJournal, WorkerSession)> {
    let mut journal = WorkerJournal::open(path)?;
    let cluster = ClusterId::new();
    journal.join_cluster(cluster, &ContentDigest::of(b"cluster CA"), Role::Worker)?;
    let agent = journal.begin_agent()?.tag;
    journal.accept_controller_epoch(NonZeroU64::MIN)?;
    let session = WorkerSession {
        cluster,
        node: journal.node_id()?,
        agent,
        controller_epoch: NonZeroU64::MIN,
    };
    Ok((journal, session))
}

// An enrolled journal and the first command for a new instance, shaped as a
// controller creates it.
pub(crate) struct Fixture {
    pub(crate) root: tempfile::TempDir,

    pub(crate) journal: WorkerJournal,

    pub(crate) delivery: Delivery,
}

impl Fixture {
    pub(crate) fn create() -> Result<Self> {
        let root = tempfile::tempdir()?;
        fs::create_dir(root.path().join("worker"))?;
        let (journal, session) = enrolled_journal(&root.path().join("worker/worker.db"))?;
        let spec = spec("accepted")?;
        let pending = ObservedState::Pending {
            stage: StartupStage::Admission,
            reason: None,
        };
        let instance = Instance {
            created_by: None,
            startup_workspaces: Vec::new(),
            job_group: None,
            worker: session.node,
            gpu_kind: None,
            network_mib: DEFAULT_NETWORK_MIB,
            publisher: None,
            script_host: false,
            pruned_attempts: 0,
            restart: Control::new(spec.restart),
            completion: None,
            replaced_by: None,
            id: InstanceId::new(),
            project: ProjectId::DEFAULT,
            attempt: AttemptId::new(),
            previous_attempt: None,
            arrived: false,
            spec,
            creation_input: None,
            desired: DesiredState::Running,
            observed: pending.clone(),
            operation: OperationId::new(),
            sleep: None,
            saves: Saves::default(),
            sleep_error: None,
            lifetime_ends: None,
            handover: None,
            fault: None,
        };
        let attempts = vec![Attempt {
            id: instance.attempt,
            instance: instance.id,
            observed: pending,
        }];
        let delivery = Delivery {
            session,
            command: Command {
                checkpoints: Vec::new(),
                restore: None,
                arm: None,
                management: Vec::new(),
                collect: Vec::new(),
                protocol: versions::CLUSTER_PROTOCOL,
                sequence: NonZeroU64::MIN,
                instance,
                attempts,
            },
        };
        Ok(Self {
            root,
            journal,
            delivery,
        })
    }

    pub(crate) fn path(&self) -> PathBuf {
        self.root.path().join("worker/worker.db")
    }
}
