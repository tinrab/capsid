//! Session ownership and termination barriers, including same-VM service recovery.

use std::env;
use std::fs;
use std::io::{self, Write as _};
use std::os::fd::OwnedFd;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use cell_protocol::workspace::{
    Access, DataRequest, DataResponse, MAX_SESSIONS, StorageGrantState, VERSION,
};
use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};
use vsock::VsockStream;

use super::Service;
use crate::journal::{Journal, Session};

fn start_ticks(pid: u32) -> io::Result<Option<u64>> {
    let stat = match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(stat) => stat,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let (_, fields) = stat
        .rsplit_once(") ")
        .ok_or_else(|| io::Error::other("invalid process identity"))?;
    let mut fields = fields.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X")) {
        return Ok(None);
    }
    let ticks = fields
        .nth(18)
        .ok_or_else(|| io::Error::other("missing process start identity"))?
        .parse()
        .map_err(io::Error::other)?;
    Ok(Some(ticks))
}

pub(super) fn recover(journal: &Journal, boot: &str) -> io::Result<()> {
    if journal.boot != boot {
        return Ok(());
    }
    for session in journal.sessions.values() {
        if start_ticks(session.pid)? != Some(session.start_ticks) {
            continue;
        }
        let pid = Pid::from_raw(session.pid as i32)
            .ok_or_else(|| io::Error::other("invalid session PID"))?;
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
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let mut live = false;
        for session in journal.sessions.values() {
            live |= start_ticks(session.pid)? == Some(session.start_ticks);
        }
        if !live {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(
                "old storage sessions have not confirmed termination",
            ));
        }
        thread::sleep(Duration::from_millis(10));
    }
}

impl Service {
    pub(super) fn start_session(
        &mut self,
        stream: &mut VsockStream,
        request: DataRequest,
    ) -> io::Result<()> {
        if request.version != VERSION || request.storage_attempt != self.attempt {
            return Err(io::Error::other("stale or unsupported data admission"));
        }
        let grant = self
            .journal
            .grants
            .get(&request.grant)
            .ok_or_else(|| io::Error::other("unknown data grant"))?;
        if grant.state != StorageGrantState::Active
            || grant.spec.attempt != request.attempt
            || grant.spec.storage_attempt != self.attempt
            || self.children.contains_key(&request.grant)
            || self.children.len() >= MAX_SESSIONS
        {
            return Err(io::Error::other(
                "data grant is stale, closed, busy, or at capacity",
            ));
        }
        let workspace = self
            .journal
            .workspaces
            .get(&grant.spec.workspace)
            .ok_or_else(|| io::Error::other("data grant lacks workspace"))?;
        let root = self.root.join("workspaces").join(&grant.spec.workspace);
        let output = OwnedFd::from(stream.try_clone()?);
        let child = Command::new(env::current_exe()?)
            .arg("session")
            .arg(root)
            .arg(workspace.uid.to_string())
            .arg(if grant.spec.access == Access::ReadOnly {
                "reader"
            } else {
                "writer"
            })
            .arg(std::process::id().to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::from(output))
            .stderr(Stdio::inherit())
            .spawn()?;
        let pid = child.id();
        self.children.insert(request.grant.clone(), child);
        let result = (|| {
            let ticks = start_ticks(pid)?
                .ok_or_else(|| io::Error::other("session exited before authorization"))?;
            self.journal.sessions.insert(
                request.grant.clone(),
                Session {
                    pid,
                    start_ticks: ticks,
                },
            );
            self.persist()?;
            // Persist ownership before releasing the gate. The child cannot consume
            // application bytes or access the workspace while the outcome is uncertain.
            cell_protocol::write_frame(
                stream,
                &DataResponse::Connected {
                    grant: request.grant.clone(),
                },
            )?;
            stream.set_read_timeout(None)?;
            stream.set_write_timeout(None)?;
            let child = self
                .children
                .get_mut(&request.grant)
                .ok_or_else(|| io::Error::other("session disappeared"))?;
            let mut gate = child
                .stdin
                .take()
                .ok_or_else(|| io::Error::other("session gate missing"))?;
            gate.write_all(b"G")
        })();
        if result.is_err() {
            self.stop_sessions(Some(&request.grant))?;
            self.persist()?;
        }
        result
    }

    pub(super) fn reap(&mut self) -> io::Result<()> {
        let mut ended = Vec::new();
        for (id, child) in &mut self.children {
            if child.try_wait()?.is_some() {
                ended.push(id.clone());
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

    pub(super) fn stop_sessions(&mut self, grant: Option<&str>) -> io::Result<()> {
        let ids: Vec<_> = self
            .children
            .keys()
            .filter(|id| grant.is_none_or(|grant| id.as_str() == grant))
            .cloned()
            .collect();
        // Signal all selected processes first; the deadline is shared, not per child.
        for id in &ids {
            let child = self
                .children
                .get_mut(id)
                .ok_or_else(|| io::Error::other("session disappeared"))?;
            if child.try_wait()?.is_none() {
                child.kill()?;
            }
        }
        let deadline = Instant::now() + Duration::from_secs(2);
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
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "storage session termination unconfirmed",
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}
