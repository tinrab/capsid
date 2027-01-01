use std::{collections::BTreeSet, fs, num::NonZeroU64, path::PathBuf};

use capsid_core::testing::Result;
use capsid_model::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, ObservedState, OperationId, ProjectId,
    StartupStage,
    execution::{Command, Delivery},
    project::DEFAULT_NETWORK_MIB,
    restart::Control,
    standby::Saves,
    testing::instance_spec,
    time::UnixMillis,
    versions,
};

use crate::{WorkerJournal, testing::enrolled_journal};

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
        let spec = instance_spec();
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
            stalled_since: None,
            lifetime_ends_at: None,
            runs_since: UnixMillis::from_ms(0),
            changes: 0,
            handover: None,
            captured_secrets: BTreeSet::new(),
            private_address: None,
            stops_for: None,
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
