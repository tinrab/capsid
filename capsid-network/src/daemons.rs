use std::{
    fs::File,
    net::{SocketAddr, TcpStream},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, ExitStatus, Stdio},
    thread::JoinHandle,
    time::Duration,
};

use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, StateLayout};
use capsid_model::{AttemptId, ProcessIdentity, logs::RetainedLog};
use capsid_protocol::network;
use capsid_task::{Invocation, Task};
use rustix::process::{Resource, Rlimit};

use super::lease::LeaseRecord;

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(10);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(3);
const PROXY_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_PROBE_TIMEOUT: Duration = Duration::from_millis(20);
const MAX_LOG_DETAIL: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Dns,
    Gateway,
    Proxy,
}

impl Kind {
    fn task(self, attempt: AttemptId) -> Task {
        match self {
            Self::Dns => Task::NetworkDns { attempt },
            Self::Gateway => Task::NetworkGateway { attempt },
            Self::Proxy => Task::NetworkProxy { attempt },
        }
    }

    fn log(self) -> &'static str {
        match self {
            Self::Dns => "dns-log.json",
            Self::Gateway => "private-gateway-log.json",
            Self::Proxy => "proxy-log.json",
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Dns => "instance DNS service",
            Self::Gateway => "private service gateway",
            Self::Proxy => "restricted proxy",
        }
    }

    pub fn address(self) -> &'static str {
        match self {
            Self::Dns => network::DNS_ADDRESS,
            Self::Gateway => network::PRIVATE_GATEWAY_ADDRESS,
            Self::Proxy => network::PROXY_ADDRESS,
        }
    }

    pub fn startup_timeout(self) -> Duration {
        match self {
            Self::Dns | Self::Gateway => STARTUP_TIMEOUT,
            Self::Proxy => PROXY_STARTUP_TIMEOUT,
        }
    }
}

// A `capsid internal network-*` child of the supervisor with its captured log.
// Dropping a daemon kills it; a supervisor never detaches its children.
pub(crate) struct Daemon {
    kind: Kind,
    child: Child,
    log: Option<JoinHandle<capsid_host::Result<()>>>,
    log_path: PathBuf,
    pub identity: ProcessIdentity,
}

impl Daemon {
    pub(crate) fn spawn(
        root: &Path,
        directory: &AttemptDir,
        attempt: AttemptId,
        kind: Kind,
    ) -> Result<Self> {
        let mut child = Invocation::new(root, kind.task(attempt))
            .reexec()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
            return Err(abandon(
                child,
                Error::internal("network helper has no output pipes"),
            ));
        };
        let identity = match capsid_host::process_identity(child.id()) {
            Ok(identity) => identity,
            Err(error) => return Err(abandon(child, error.into())),
        };
        let log_path = directory.join(kind.log());
        Ok(Self {
            kind,
            log: Some(capsid_host::output::capture(
                stdout,
                stderr,
                log_path.clone(),
            )),
            child,
            log_path,
            identity,
        })
    }

    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    // Fails with the tail of the helper's log once it has exited.
    pub(crate) fn check(&mut self) -> Result<()> {
        if self.child.try_wait()?.is_none() {
            return Ok(());
        }

        self.finish_log()?;
        let detail = capsid_host::read_json::<RetainedLog>(&self.log_path)
            .map(|log| {
                let start = log.bytes.len().saturating_sub(MAX_LOG_DETAIL);
                String::from_utf8_lossy(&log.bytes[start..])
                    .escape_debug()
                    .to_string()
            })
            .unwrap_or_default();
        Err(Error::internal(format!(
            "{} exited: {detail}",
            self.kind.as_str()
        )))
    }

    pub(crate) fn wait_for_exit(&mut self, timeout: Duration) -> Result<Option<ExitStatus>> {
        Ok(capsid_host::poll_until(timeout, POLL_INTERVAL, || {
            self.child.try_wait()
        })?)
    }

    pub(crate) fn stop(mut self) -> Result<()> {
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
        }

        self.child.wait()?;
        self.finish_log()
    }

    fn finish_log(&mut self) -> Result<()> {
        if let Some(log) = self.log.take() {
            log.join().map_err(|_| {
                Error::internal(format!("{} log capture failed", self.kind.as_str()))
            })??;
        }
        Ok(())
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
        }

        let _ = self.child.wait();
        if let Some(log) = self.log.take() {
            let _ = log.join();
        }
    }
}

fn abandon(mut child: Child, error: Error) -> Error {
    let _ = child.kill();
    let _ = child.wait();
    error
}

pub(crate) fn listening(address: &str) -> Result<bool> {
    let address: SocketAddr = address
        .parse()
        .map_err(|error| Error::internal("invalid helper address").with_source(error))?;
    Ok(TcpStream::connect_timeout(&address, CONNECT_PROBE_TIMEOUT).is_ok())
}

// Loads the lease for a helper process and checks that the supervisor that
// spawned it still owns it, from inside the supervisor's namespace.
pub fn owned_lease(root: &Path, attempt: AttemptId) -> Result<LeaseRecord> {
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    let lease = LeaseRecord::read(&root.attempt(attempt))?
        .ok_or_else(|| Error::not_found("network lease is missing"))?;
    let parent = rustix::process::getppid().map(|pid| pid.as_raw_pid().unsigned_abs());
    if lease.attempt != attempt
        || lease.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::process_is_live(&lease.supervisor)?
        || parent != Some(lease.supervisor.pid)
        || namespace("/proc/thread-self/ns/net")?
            != namespace(&format!("/proc/{}/ns/net", lease.supervisor.pid))?
    {
        return Err(Error::denied("network helper supervisor ownership changed"));
    }
    Ok(lease)
}

pub(crate) fn namespace(path: &str) -> Result<u64> {
    Ok(File::open(path)?.metadata()?.ino())
}

// Lowers each limit to at most `limit`, keeping a lower inherited one.
pub fn limit_resources(limits: &[(Resource, u64)]) -> Result<()> {
    for &(resource, limit) in limits {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
            resource,
            Rlimit {
                current: Some(inherited.current.map_or(limit, |value| value.min(limit))),
                maximum: Some(inherited.maximum.map_or(limit, |value| value.min(limit))),
            },
        )?;
    }
    Ok(())
}
