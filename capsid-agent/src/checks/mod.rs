use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpStream},
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use capsid_protocol::{
    ExitOutcome, Probe, Timing,
    check::{CheckResult, Status},
};
use capsid_relay::StopFlag;
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};

use crate::{
    identity::ApplicationRoot,
    process::{LaunchContext, Process, spawn},
};

const STALE_MARGIN: Duration = Duration::from_millis(200);

const MAX_HEADERS: usize = 8192;

const PROBE_STACK_BYTES: usize = 128 * 1024;

// One running check of an application: a file the application writes, a
// thread that checks a port, or a command the agent runs from its loop.
pub(crate) enum Check {
    File { path: String },

    Port(Monitor),

    Command(CommandCheck),
}

impl Check {
    pub(crate) fn start(probe: &Probe) -> io::Result<Self> {
        Ok(match probe {
            Probe::File { path } => Self::File { path: path.clone() },
            Probe::Http(http) => Self::Port(Monitor::start(
                Target::Http {
                    port: http.port.get(),
                    path: http.path.clone(),
                },
                http.timing,
            )?),
            Probe::Tcp(tcp) => Self::Port(Monitor::start(
                Target::Tcp {
                    port: tcp.port.get(),
                },
                tcp.timing,
            )?),
            Probe::Command(command) => {
                Self::Command(CommandCheck::new(command.argv.clone(), command.timing))
            }
        })
    }

    pub(crate) fn status(&self, root: &ApplicationRoot) -> Status {
        match self {
            Self::File { path } => Status::file(root.ready_file(path)),
            Self::Port(monitor) => monitor.status(),
            Self::Command(command) => command.status.clone(),
        }
    }

    // Starts a due command check and settles one that finished or overran.
    pub(crate) fn tick(&mut self, context: &LaunchContext) {
        if let Self::Command(command) = self {
            command.tick(context);
        }
    }

    // Whether `pid` was this check's command; the agent reaps every child.
    pub(crate) fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
        match self {
            Self::Command(command) => command.exited(pid, outcome),
            Self::File { .. } | Self::Port(_) => false,
        }
    }
}

enum Target {
    Http { port: u16, path: String },

    Tcp { port: u16 },
}

#[derive(Default)]
struct Observation {
    status: Status,
    checked_at: Option<Instant>,
}

pub(crate) struct Monitor {
    state: Arc<Mutex<Observation>>,
    stop: StopFlag,
    worker: Option<JoinHandle<()>>,
    stale_after: Duration,
}

impl Monitor {
    fn start(target: Target, timing: Timing) -> io::Result<Self> {
        let interval = Duration::from_millis(timing.interval_ms);
        let timeout = Duration::from_millis(timing.timeout_ms);
        let state = Arc::new(Mutex::new(Observation::default()));
        let stop = StopFlag::default();
        let (output, stopped) = (Arc::clone(&state), stop.clone());
        let worker = thread::Builder::new()
            .name("check".into())
            .stack_size(PROBE_STACK_BYTES)
            .spawn(move || {
                while !stopped.is_stopped() {
                    let started = Instant::now();
                    let result = match &target {
                        Target::Http { port, path } => check(*port, path, timeout),
                        Target::Tcp { port } => connect(*port, timeout),
                    };
                    let mut state = capsid_core::sync::lock(&output);
                    state.status.observe(
                        result,
                        timing.success_threshold,
                        timing.failure_threshold,
                    );
                    state.checked_at = Some(Instant::now());
                    drop(state);
                    // park is interrupted by Drop; there is never a queue of checks.
                    while !stopped.is_stopped() {
                        let remaining = interval.saturating_sub(started.elapsed());
                        if remaining.is_zero() {
                            break;
                        }

                        thread::park_timeout(remaining);
                    }
                }
            })?;
        Ok(Self {
            state,
            stop,
            worker: Some(worker),
            stale_after: interval + timeout + STALE_MARGIN,
        })
    }

    pub(crate) fn status(&self) -> Status {
        if self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            return unavailable(CheckResult::WorkerStopped);
        }

        let state = capsid_core::sync::lock(&self.state);
        if state
            .checked_at
            .is_some_and(|last| last.elapsed() > self.stale_after)
        {
            return unavailable(CheckResult::Stale);
        }
        state.status.clone()
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            // At most one in-flight operation remains, bounded by its whole-check
            // deadline. The host stop deadline independently fences the VM.
            let _ = worker.join();
        }
    }
}

fn unavailable(result: CheckResult) -> Status {
    Status {
        last_result: Some(result),
        ..Status::default()
    }
}

fn check(port: u16, path: &str, timeout: Duration) -> CheckResult {
    let deadline = Instant::now() + timeout;
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let result = (|| -> io::Result<CheckResult> {
        let mut stream = TcpStream::connect_timeout(&address, timeout)?;
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\nUser-Agent: capsid-readiness/1\r\n\r\n"
        );
        let mut sent = 0;
        while sent < request.len() {
            stream.set_write_timeout(Some(remaining(deadline)?))?;
            let count = stream.write(&request.as_bytes()[sent..])?;
            if count == 0 {
                return Ok(CheckResult::ConnectionFailed);
            }

            sent += count;
        }

        let mut headers = Vec::with_capacity(1024);
        let mut chunk = [0; 512];
        loop {
            stream.set_read_timeout(Some(remaining(deadline)?))?;
            let count = stream.read(&mut chunk)?;
            if count == 0 {
                return Ok(CheckResult::InvalidResponse);
            }

            headers.extend_from_slice(&chunk[..count]);
            if let Some(result) = parse_headers(&headers) {
                return Ok(result);
            }
            if headers.len() >= MAX_HEADERS {
                return Ok(CheckResult::InvalidResponse);
            }
        }
    })();
    match result {
        Ok(result) => result,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            CheckResult::Timeout
        }
        Err(_) => CheckResult::ConnectionFailed,
    }
}

fn remaining(deadline: Instant) -> io::Result<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|value| !value.is_zero())
        .ok_or_else(|| io::ErrorKind::TimedOut.into())
}

fn parse_headers(bytes: &[u8]) -> Option<CheckResult> {
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut response = httparse::Response::new(&mut fields);
    match response.parse(bytes) {
        Ok(httparse::Status::Partial) => None,
        Ok(httparse::Status::Complete(end))
            if end <= MAX_HEADERS && matches!(response.version, Some(0 | 1)) =>
        {
            Some(match response.code {
                Some(200..=299) => CheckResult::Success,
                Some(code @ 100..=599) => CheckResult::HttpStatus { code },
                _ => CheckResult::InvalidResponse,
            })
        }
        _ => Some(CheckResult::InvalidResponse),
    }
}

struct Running {
    process: Process,
    deadline: Instant,
    timed_out: bool,
}

pub(crate) struct CommandCheck {
    argv: Vec<String>,
    timing: Timing,
    status: Status,
    next: Instant,
    running: Option<Running>,
}

impl CommandCheck {
    fn new(argv: Vec<String>, timing: Timing) -> Self {
        Self {
            argv,
            timing,
            status: Status::default(),
            next: Instant::now(),
            running: None,
        }
    }

    fn observe(&mut self, result: CheckResult) {
        self.status.observe(
            result,
            self.timing.success_threshold,
            self.timing.failure_threshold,
        );
    }

    fn tick(&mut self, context: &LaunchContext) {
        let now = Instant::now();
        if let Some(running) = &mut self.running {
            if !running.timed_out && now >= running.deadline {
                running.timed_out = true;
                let _ = killpg(running.process.pid, Signal::SIGKILL);
                self.observe(CheckResult::Timeout);
            }
            return;
        }

        if now < self.next {
            return;
        }

        self.next = now + Duration::from_millis(self.timing.interval_ms);
        match spawn(&self.argv, context, None) {
            Ok(process) => {
                self.running = Some(Running {
                    process,
                    deadline: now + Duration::from_millis(self.timing.timeout_ms),
                    timed_out: false,
                });
            }
            Err(_) => self.observe(CheckResult::CommandUnavailable),
        }
    }

    fn exited(&mut self, pid: Pid, outcome: ExitOutcome) -> bool {
        let Some(running) = &self.running else {
            return false;
        };
        if running.process.pid != pid {
            return false;
        }

        let timed_out = running.timed_out;
        self.running = None;
        if !timed_out {
            self.observe(match outcome {
                ExitOutcome::Code(0) => CheckResult::Success,
                outcome => CheckResult::CommandFailed { outcome },
            });
        }
        true
    }
}

fn connect(port: u16, timeout: Duration) -> CheckResult {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    match TcpStream::connect_timeout(&address, timeout) {
        Ok(_) => CheckResult::Success,
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            CheckResult::Timeout
        }
        Err(_) => CheckResult::ConnectionFailed,
    }
}

#[cfg(test)]
mod tests;
