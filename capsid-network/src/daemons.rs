use std::{
    fs::File,
    net::{SocketAddr, TcpStream},
    os::unix::fs::MetadataExt,
    path::PathBuf,
    process::{Child, ChildStderr, ChildStdin, ChildStdout, ExitStatus, Stdio},
    thread::JoinHandle,
    time::Duration,
};

use capsid_core::thread::JoinExt as _;
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, StateRoot, output};
use capsid_model::{AttemptId, ProcessIdentity, logs::RetainedLog};
use capsid_protocol::network;
use capsid_task::{Invocation, Task};

use crate::{command::THREAD_NAMESPACE, lease::LeaseRecord};

pub(crate) const POLL_INTERVAL: Duration = Duration::from_millis(10);
const STARTUP_TIMEOUT: Duration = Duration::from_secs(3);
const PROXY_STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
const CONNECT_PROBE_TIMEOUT: Duration = Duration::from_millis(20);
const MAX_LOG_DETAIL: usize = 4096;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Dns,
    Gateway,
    Proxy,
    Uplink,
}

impl Kind {
    fn task(self, attempt: AttemptId) -> Task {
        match self {
            Self::Dns => Task::NetworkDns { attempt },
            Self::Gateway => Task::NetworkGateway { attempt },
            Self::Proxy => Task::NetworkProxy { attempt },
            Self::Uplink => Task::NetworkUplink { attempt },
        }
    }

    fn log(self, directory: &AttemptDir) -> PathBuf {
        match self {
            Self::Dns => directory.dns_log(),
            Self::Gateway => directory.gateway_log(),
            Self::Proxy => directory.proxy_log(),
            Self::Uplink => directory.uplink_log(),
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Dns => "instance DNS service",
            Self::Gateway => "private service gateway",
            Self::Proxy => "restricted proxy",
            Self::Uplink => "network uplink",
        }
    }

    // Where a helper listens once it is ready; the uplink listens nowhere in
    // the attempt's namespace.
    pub(crate) fn address(self) -> Option<&'static str> {
        match self {
            Self::Dns => Some(network::DNS_ADDRESS),
            Self::Gateway => Some(network::PRIVATE_GATEWAY_ADDRESS),
            Self::Proxy => Some(network::PROXY_ADDRESS),
            Self::Uplink => None,
        }
    }

    pub(crate) fn startup_timeout(self) -> Duration {
        match self {
            Self::Dns | Self::Gateway | Self::Uplink => STARTUP_TIMEOUT,
            Self::Proxy => PROXY_STARTUP_TIMEOUT,
        }
    }
}

// A `capsid internal network-*` child of the supervisor with its captured log.
// Dropping a daemon kills it; a supervisor never detaches its children.
pub(crate) struct Daemon {
    kind: Kind,
    child: Child,
    start: Option<ChildStdin>,
    // The output of a helper that waits for its start token, captured once it
    // is released: capturing takes threads, and the supervisor must have one
    // to make the attempt's user namespace first.
    output: Option<(ChildStdout, ChildStderr)>,
    log: Option<JoinHandle<capsid_host::Result<()>>>,
    log_path: PathBuf,
    pub identity: ProcessIdentity,
}

impl Daemon {
    pub(crate) fn spawn(
        root: &StateRoot,
        directory: &AttemptDir,
        attempt: AttemptId,
        kind: Kind,
    ) -> Result<Self> {
        // The uplink waits for a start token, sent once the attempt's namespaces
        // exist.
        let stdin = if kind == Kind::Uplink {
            Stdio::piped()
        } else {
            Stdio::null()
        };
        let mut child = Invocation::new(root, kind.task(attempt))
            .reexec()
            .stdin(stdin)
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
        let log_path = kind.log(directory);
        let start = child.stdin.take();
        let (output, log) = if start.is_some() {
            (Some((stdout, stderr)), None)
        } else {
            (
                None,
                Some(output::capture(stdout, stderr, log_path.clone())),
            )
        };
        Ok(Self {
            kind,
            child,
            start,
            output,
            log,
            log_path,
            identity,
        })
    }

    pub(crate) fn kind(&self) -> Kind {
        self.kind
    }

    // Lets a helper that waits for its start token go on.
    pub(crate) fn release(&mut self) -> Result<()> {
        let mut start = self
            .start
            .take()
            .ok_or_else(|| Error::internal("network helper was already released"))?;
        if let Some((stdout, stderr)) = self.output.take() {
            self.log = Some(output::capture(stdout, stderr, self.log_path.clone()));
        }

        capsid_host::send_start_token(&mut start)?;
        Ok(())
    }

    // Fails with the tail of the helper's log once it has exited.
    pub(crate) fn check(&mut self) -> Result<()> {
        if self.child.try_wait()?.is_none() {
            return Ok(());
        }

        self.finish_log()?;
        let detail = capsid_host::read_json::<RetainedLog>(&self.log_path).map_or_default(|log| {
            let start = log.bytes.len().saturating_sub(MAX_LOG_DETAIL);
            String::from_utf8_lossy(&log.bytes[start..])
                .escape_debug()
                .to_string()
        });
        Err(Error::internal(format!(
            "{} exited: {detail}",
            self.kind.as_str()
        )))
    }

    pub(crate) fn wait_for_exit(&mut self, timeout: Duration) -> Result<Option<ExitStatus>> {
        Ok(capsid_core::poll_until(timeout, POLL_INTERVAL, || {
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
            log.join_named(format!("{} log capture", self.kind.as_str()))??;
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

// The caller needs the setup failure; a kill or reap failure of a child that
// already exited would only hide it.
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
pub fn owned_lease(root: &StateRoot, attempt: AttemptId) -> Result<LeaseRecord> {
    let lease = LeaseRecord::read(&root.attempt(attempt))?
        .ok_or_else(|| Error::not_found("network lease is missing"))?;
    if lease.attempt != attempt
        || lease.host_boot_id != capsid_host::boot_id()?
        || !capsid_host::bind_to_owner(&lease.supervisor)?
        || namespace(THREAD_NAMESPACE)?
            != namespace(&format!("/proc/{}/ns/net", lease.supervisor.pid))?
    {
        return Err(Error::denied("network helper supervisor ownership changed"));
    }
    Ok(lease)
}

pub(crate) fn namespace(path: &str) -> Result<u64> {
    Ok(File::open(path)?.metadata()?.ino())
}
