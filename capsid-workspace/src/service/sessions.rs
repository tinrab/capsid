use std::{
    env,
    io::Write as _,
    os::fd::OwnedFd,
    process::{self, Command, Stdio},
    time::Duration,
};

use capsid_core::{IgnoreNotFound, poll_until, procfs};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    VERSION, WorkspaceGrantId,
    workspace::{Access, DataRequest, DataResponse, MAX_SESSIONS, StorageGrantState},
    write_frame,
};
use capsid_relay::Handshake;
use rustix::{
    io::Errno,
    process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal},
};
use uuid::Uuid;

use crate::{
    Role, SESSION_GATE,
    conversion::to_i32,
    journal::{Journal, Session},
    service::Service,
};

const TERMINATION_TIMEOUT: Duration = Duration::from_secs(2);

const TERMINATION_INTERVAL: Duration = Duration::from_millis(10);

fn start_ticks(pid: u32) -> Result<Option<u64>> {
    Ok(procfs::stat(pid)
        .ignore_not_found()?
        .filter(|stat| !stat.exited())
        .map(|stat| stat.start_ticks))
}

pub(crate) fn recover(journal: &Journal, boot: Uuid) -> Result<()> {
    if journal.boot != boot {
        return Ok(());
    }

    for session in journal.sessions.values() {
        if start_ticks(session.pid)? != Some(session.start_ticks) {
            continue;
        }

        let pid = Pid::from_raw(to_i32(session.pid, "session PID")?)
            .ok_or_else(|| Error::corrupt("the storage journal holds an invalid session PID"))?;
        let handle = match pidfd_open(pid, PidfdFlags::empty()) {
            Ok(handle) => handle,
            Err(Errno::SRCH) => continue,
            Err(error) => return Err(error.into()),
        };
        // Recheck after opening the pidfd: PID reuse cannot redirect the signal.
        if start_ticks(session.pid)? == Some(session.start_ticks) {
            match pidfd_send_signal(&handle, Signal::KILL) {
                Ok(()) | Err(Errno::SRCH) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    poll_until::<_, Error>(TERMINATION_TIMEOUT, TERMINATION_INTERVAL, || {
        for session in journal.sessions.values() {
            if start_ticks(session.pid)? == Some(session.start_ticks) {
                return Ok(None);
            }
        }
        Ok(Some(()))
    })?
    .ok_or_else(|| Error::conflict("old storage sessions have not confirmed termination"))
}

impl Service {
    pub(crate) fn start_session(
        &mut self,
        stream: &mut Handshake,
        request: DataRequest,
    ) -> Result<()> {
        if request.version != VERSION || request.storage_attempt != self.attempt {
            return Err(Error::conflict("stale or unsupported data admission"));
        }

        let grant = self
            .journal
            .grants
            .get(&request.grant)
            .ok_or_else(|| Error::not_found("unknown data grant"))?;
        if grant.state != StorageGrantState::Active
            || grant.spec.attempt != request.attempt
            || grant.spec.storage_attempt != self.attempt
            || self.children.contains_key(&request.grant)
            || self.children.len() >= MAX_SESSIONS
        {
            return Err(Error::conflict(
                "data grant is stale, closed, busy, or at capacity",
            ));
        }

        let workspace = self
            .journal
            .workspaces
            .get(&grant.spec.workspace)
            .ok_or_else(|| Error::internal("data grant lacks workspace"))?;
        let root = self.workspace_root(grant.spec.workspace);
        let output = OwnedFd::from(stream.socket().try_clone()?);
        let role = match grant.spec.access {
            Access::ReadOnly => Role::Reader,
            Access::ReadWrite => Role::Writer,
        };
        let child = Command::new(env::current_exe()?)
            .arg("session")
            .arg(root)
            .arg(workspace.uid.to_string())
            .arg(role.as_str())
            .arg(process::id().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::from(output))
            .stderr(Stdio::inherit())
            .spawn()?;
        let pid = child.id();
        self.children.insert(request.grant, child);
        let result = (|| {
            let ticks = start_ticks(pid)?
                .ok_or_else(|| Error::conflict("session exited before authorization"))?;
            self.journal.sessions.insert(
                request.grant,
                Session {
                    pid,
                    start_ticks: ticks,
                },
            );
            self.persist()?;
            // Persist ownership before releasing the gate. The child cannot consume
            // application bytes or access the workspace while the outcome is uncertain.
            write_frame(
                stream,
                &DataResponse::Connected {
                    grant: request.grant,
                },
            )?;
            // The child shares this socket; its SFTP stream must not inherit
            // the handshake deadline.
            stream.socket().set_read_timeout(None)?;
            stream.socket().set_write_timeout(None)?;
            let child = self
                .children
                .get_mut(&request.grant)
                .ok_or_else(|| Error::internal("session disappeared"))?;
            let mut gate = child
                .stdin
                .take()
                .ok_or_else(|| Error::internal("session gate missing"))?;
            Ok(gate.write_all(&[SESSION_GATE])?)
        })();
        if result.is_err() {
            self.stop_sessions(Some(request.grant))?;
            self.persist()?;
        }
        result
    }

    pub(crate) fn reap(&mut self) -> Result<()> {
        let mut ended = Vec::new();
        for (id, child) in &mut self.children {
            if child.try_wait()?.is_some() {
                ended.push(*id);
            }
        }

        if ended.is_empty() {
            return Ok(());
        }

        for id in ended {
            self.children.remove(&id);
            self.journal.sessions.remove(&id);
        }
        self.persist()
    }

    pub(crate) fn stop_sessions(&mut self, grant: Option<WorkspaceGrantId>) -> Result<()> {
        let ids: Vec<_> = self
            .children
            .keys()
            .filter(|id| grant.is_none_or(|grant| **id == grant))
            .copied()
            .collect();
        // Signal all selected processes first; the deadline is shared, not per child.
        for id in &ids {
            let child = self
                .children
                .get_mut(id)
                .ok_or_else(|| Error::internal("session disappeared"))?;
            if child.try_wait()?.is_none() {
                child.kill()?;
            }
        }

        poll_until::<_, Error>(TERMINATION_TIMEOUT, TERMINATION_INTERVAL, || {
            let mut pending = false;
            for id in &ids {
                if let Some(child) = self.children.get_mut(id) {
                    if child.try_wait()?.is_some() {
                        self.children.remove(id);
                        self.journal.sessions.remove(id);
                    } else {
                        pending = true;
                    }
                }
            }
            Ok((!pending).then_some(()))
        })?
        .ok_or_else(|| Error::timed_out("storage session termination timed out"))
    }
}
