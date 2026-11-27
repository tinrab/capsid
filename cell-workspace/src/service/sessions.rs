use std::{
    env, fs, io,
    io::Write as _,
    os::fd::OwnedFd,
    process::{self, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use cell_guest::{Error, Result};
use cell_protocol::{
    VERSION,
    WorkspaceGrantId,
    workspace::{Access, DataRequest, DataResponse, MAX_SESSIONS, StorageGrantState},
    write_frame,
};
use cell_relay::Handshake;
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};

use super::Service;
use crate::{
    Role, SESSION_GATE,
    journal::{Journal, Session},
};

const TERMINATION_TIMEOUT: Duration = Duration::from_secs(2);

const TERMINATION_POLL: Duration = Duration::from_millis(10);

fn start_ticks(pid: u32) -> Result<Option<u64>> {
    let stat = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let (_, fields) = stat
        .rsplit_once(") ")
        .ok_or(Error::Corrupt("invalid process identity"))?;
    let mut fields = fields.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        return Ok(None);
    }

    let ticks = fields
        .nth(18)
        .ok_or(Error::Corrupt("missing process start identity"))?
        .parse()
        .map_err(|_| Error::Corrupt("invalid process start identity"))?;
    Ok(Some(ticks))
}

pub(crate) fn recover(journal: &Journal, boot: &str) -> Result<()> {
    if journal.boot != boot {
        return Ok(());
    }

    for session in journal.sessions.values() {
        if start_ticks(session.pid)? != Some(session.start_ticks) {
            continue;
        }

        let pid =
            Pid::from_raw(session.pid as i32).ok_or(Error::Invalid("invalid session PID"))?;
        let handle = match pidfd_open(pid, PidfdFlags::empty()) {
            Ok(handle) => handle,
            Err(rustix::io::Errno::SRCH) => continue,
            Err(error) => return Err(error.into()),
        };
        // Recheck after opening the pidfd: PID reuse cannot redirect the signal.
        if start_ticks(session.pid)? == Some(session.start_ticks) {
            match pidfd_send_signal(&handle, Signal::KILL) {
                Ok(()) | Err(rustix::io::Errno::SRCH) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    let deadline = Instant::now() + TERMINATION_TIMEOUT;
    loop {
        let mut live = false;
        for session in journal.sessions.values() {
            live |= start_ticks(session.pid)? == Some(session.start_ticks);
        }

        if !live {
            return Ok(());
        }

        if Instant::now() >= deadline {
            return Err(Error::Conflict(
                "old storage sessions have not confirmed termination",
            ));
        }

        thread::sleep(TERMINATION_POLL);
    }
}

impl Service {
    pub(crate) fn start_session(
        &mut self,
        stream: &mut Handshake,
        request: DataRequest,
    ) -> Result<()> {
        if request.version != VERSION || request.storage_attempt != self.attempt {
            return Err(Error::Conflict("stale or unsupported data admission"));
        }

        let grant = self
            .journal
            .grants
            .get(&request.grant)
            .ok_or(Error::NotFound("unknown data grant"))?;
        if grant.state != StorageGrantState::Active
            || grant.spec.attempt != request.attempt
            || grant.spec.storage_attempt != self.attempt
            || self.children.contains_key(&request.grant)
            || self.children.len() >= MAX_SESSIONS
        {
            return Err(Error::Conflict(
                "data grant is stale, closed, busy, or at capacity",
            ));
        }

        let workspace = self
            .journal
            .workspaces
            .get(&grant.spec.workspace)
            .ok_or(Error::NotFound("data grant lacks workspace"))?;
        let root = self
            .root
            .join("workspaces")
            .join(grant.spec.workspace.to_string());
        let output = OwnedFd::from(stream.socket().try_clone()?);
        let role = match grant.spec.access {
            Access::ReadOnly => Role::Reader,
            Access::ReadWrite => Role::Writer,
        };
        let child = Command::new(env::current_exe()?)
            .arg("session")
            .arg(root)
            .arg(workspace.uid.to_string())
            .arg(role.argument())
            .arg(process::id().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::from(output))
            .stderr(Stdio::inherit())
            .spawn()?;
        let pid = child.id();
        self.children.insert(request.grant, child);
        let result = (|| {
            let ticks =
                start_ticks(pid)?.ok_or(Error::Conflict("session exited before authorization"))?;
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
                .ok_or(Error::NotFound("session disappeared"))?;
            let mut gate = child
                .stdin
                .take()
                .ok_or(Error::NotFound("session gate missing"))?;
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
                .ok_or(Error::NotFound("session disappeared"))?;
            if child.try_wait()?.is_none() {
                child.kill()?;
            }
        }

        let deadline = Instant::now() + TERMINATION_TIMEOUT;
        loop {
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

            if !pending {
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(Error::TimedOut("storage session termination"));
            }

            thread::sleep(TERMINATION_POLL);
        }
    }
}
