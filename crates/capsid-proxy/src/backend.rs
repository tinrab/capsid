use std::{num::NonZeroU16, os::unix::net::UnixStream};

use capsid_attempt::{Snapshot, SupervisorConfig};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{AttemptId, DesiredState, Instance, InstanceId, NodeId};
use capsid_protocol::forwarding;
use capsid_runtime::Channel;
use capsid_worker_journal::WorkerJournal;

// A guest port that a remote worker asked this worker to open.
pub struct Backend {
    pub node: NodeId,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub port: NonZeroU16,

    // For someone who may run commands in the sandbox, and so may reach a port
    // that it doesn't declare.
    pub attached: bool,

    // Whether it also takes a connection while its readiness check fails.
    pub unready: bool,
}

pub struct Running {
    pub instance: Instance,

    pub config: SupervisorConfig,

    pub status: Snapshot,
}

impl Backend {
    // Opens the guest's forwarding port after `admits` accepts the running attempt.
    // Payload starts only after the guest accepts the handshake.
    pub fn open(
        &self,
        root: &StateRoot,
        admits: impl FnOnce(&Running) -> Result<()>,
    ) -> Result<UnixStream> {
        let journal = WorkerJournal::open(&root.worker_db())?;
        let instance = journal.find_execution_instance(self.instance)?;
        if journal.node_id()? != self.node
            || instance.attempt != self.attempt
            || instance.desired != DesiredState::Running
        {
            return Err(Error::denied("forwarded attempt is no longer active"));
        }

        let not_ready = || Error::denied("forwarding requires the current ready application VM");
        let probed = instance.spec.process.readiness.is_some();
        let running = Running {
            instance,
            config: SupervisorConfig::load(root, self.attempt)?,
            status: Snapshot::load(root, self.attempt)?.ok_or_else(not_ready)?,
        };
        let observed = &running.status.observed;
        let takes = observed.serves_traffic(probed) || self.unready && observed.runs();
        if running.config.instance != self.instance || !takes {
            return Err(not_ready());
        }

        admits(&running)?;
        let request = if self.attached {
            forwarding::Request::attached(self.attempt, self.port)
        } else {
            forwarding::Request::new(self.attempt, self.port)
        };
        Ok(Channel::of(root, &running.config.launch()).forward(&request)?)
    }
}
