use std::{num::NonZeroU16, os::unix::net::UnixStream, path::Path};

use cell_model::{AttemptId, DesiredState, Instance, InstanceId, NodeId};
use cell_protocol::{forwarding, read_frame, write_frame};

use crate::{
    error::{Error, Result},
    host::{self, StateLayout},
    runtime::Channel,
    store::WorkerJournal,
    supervisor::{Snapshot, SupervisorConfig},
};

// A guest port that a remote worker asked this worker to open.
pub(crate) struct Backend {
    pub(crate) node: NodeId,
    pub(crate) instance: InstanceId,
    pub(crate) attempt: AttemptId,
    pub(crate) port: NonZeroU16,
}

pub(crate) struct Running {
    pub(crate) instance: Instance,
    pub(crate) config: SupervisorConfig,
    pub(crate) status: Snapshot,
}

impl Backend {
    // Opens the guest's forwarding port after `admits` accepts the running attempt.
    // Payload starts only after the guest accepts the declared-port handshake.
    pub(crate) fn open(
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
            config: host::read_json(&directory.supervisor())?,
            status: host::read_json(&directory.status())?,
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
            cell_protocol::ports::FORWARDING,
            forwarding::CONNECT_TIMEOUT,
        )?;
        let attempt = self.attempt.to_string();
        write_frame(
            &mut guest,
            &forwarding::Request::new(attempt.clone(), self.port),
        )?;
        let response: forwarding::Response = read_frame(&mut guest)?;
        response.verify(&attempt).map_err(|error| {
            Error::denied("guest rejected the forwarded connection").with_source(error)
        })?;
        let socket: UnixStream = guest.into_socket().into();
        socket.set_nonblocking(true)?;
        Ok(socket)
    }
}
