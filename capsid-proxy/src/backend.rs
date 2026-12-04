use std::{num::NonZeroU16, os::unix::net::UnixStream, path::Path};

use capsid_host::StateLayout;
use capsid_model::{AttemptId, DesiredState, Instance, InstanceId, NodeId};
use capsid_protocol::{forwarding, read_frame, write_frame};
use capsid_runtime::Channel;
use capsid_worker_journal::WorkerJournal;

use capsid_attempt::{Snapshot, SupervisorConfig};
use capsid_error::{Error, Result};

// A guest port that a remote worker asked this worker to open.
pub struct Backend {
    pub node: NodeId,
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub port: NonZeroU16,
}

pub struct Running {
    pub instance: Instance,
    pub config: SupervisorConfig,
    pub status: Snapshot,
}

impl Backend {
    // Opens the guest's forwarding port after `admits` accepts the running attempt.
    // Payload starts only after the guest accepts the declared-port handshake.
    pub fn open(
        &self,
        root: &Path,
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

        let directory = root.attempt(self.attempt);
        let running = Running {
            instance,
            config: capsid_host::read_json(&directory.supervisor())?,
            status: capsid_host::read_json(&directory.status())?,
        };
        if running.config.instance != self.instance
            || running.config.attempt != self.attempt
            || !running
                .status
                .observed
                .serves_traffic(running.instance.spec.process.readiness.is_some())
        {
            return Err(Error::denied(
                "forwarding requires the current ready application VM",
            ));
        }

        admits(&running)?;
        let mut guest = Channel::of(root, &running.config.launch()).connect(
            capsid_protocol::ports::FORWARDING,
            forwarding::CONNECT_TIMEOUT,
        )?;
        write_frame(
            &mut guest,
            &forwarding::Request::new(self.attempt, self.port),
        )?;
        let response: forwarding::Response = read_frame(&mut guest)?;
        response.verify(self.attempt).map_err(|error| {
            Error::denied("guest rejected the forwarded connection").with_source(error)
        })?;
        let socket: UnixStream = guest.into_socket().into();
        socket.set_nonblocking(true)?;
        Ok(socket)
    }
}
