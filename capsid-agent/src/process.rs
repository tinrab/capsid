use std::{
    collections::{BTreeMap, VecDeque},
    ffi::CString,
    io::{self, Read},
    mem,
    os::{fd::BorrowedFd, unix::process::CommandExt},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
};

use capsid_core::{
    len_u64,
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    ExecState, ExitOutcome, GuestResult, LOG_RETENTION_BYTES, MAX_EXEC_OUTPUT, MAX_LOG_CHUNK,
    ProcessSettings, boot::Platform, validate_process_input,
};
use nix::{sys::signal, unistd};
use rustix::{
    process::{Pid, Signal, chdir, kill_process_group},
    thread::{
        CapabilitySet, LinkNameSpaceType, capabilities, move_into_link_name_space,
        remove_capability_from_bounding_set, set_capabilities, set_thread_gid, set_thread_groups,
        set_thread_uid,
    },
};

use crate::{conversion::to_usize, identity::Identity, namespace, platform};

const CAPTURE_BUFFER_BYTES: usize = bytes_usize(4 * KIB);

const PATH: &str = "/bin:/usr/bin";

// Kills every process but PID 1 and the caller, which kill(-1) excludes. The
// PID-1 guard in main keeps this from ever running on a host. rustix has no
// call that signals every process.
pub(crate) fn kill_all() {
    let _ = signal::kill(unistd::Pid::from_raw(-1), signal::Signal::SIGKILL);
}

pub(crate) fn to_signal(number: i32) -> Result<Signal> {
    Signal::from_named_raw(number).ok_or_else(|| Error::invalid(format!("unknown signal {number}")))
}

pub(crate) struct LaunchContext {
    pub(crate) identity: Identity,

    pub(crate) settings: ProcessSettings,

    pub(crate) env: BTreeMap<String, String>,
}

#[derive(Default)]
struct Output {
    stdout: Vec<u8>,

    stderr: Vec<u8>,

    truncated: bool,

    drained: usize,
}

pub(crate) struct Process {
    pub(crate) pid: Pid,

    pub(crate) outcome: Option<ExitOutcome>,

    output: Arc<Mutex<Output>>,
}

impl Process {
    #[cfg(test)]
    pub(crate) fn tracked(pid: Pid) -> Self {
        Self {
            pid,
            outcome: None,
            output: Arc::default(),
        }
    }

    pub(crate) fn is_running(&self) -> bool {
        self.outcome.is_none()
    }

    pub(crate) fn state(&self) -> ExecState {
        let output = lock(&self.output);
        match (self.outcome, output.drained) {
            (Some(outcome), 2) => ExecState::Exited {
                outcome,
                stdout: output.stdout.clone(),
                stderr: output.stderr.clone(),
                truncated: output.truncated,
            },
            _ => ExecState::Running,
        }
    }
}

#[derive(Default)]
pub(crate) struct LogBuffer {
    bytes: VecDeque<u8>,

    end: u64,
}

// Where a process's output goes besides its own capture: the attempt's log,
// with each line led by `[prefix] ` for a process other than the application.
#[derive(Clone)]
pub(crate) struct Sink {
    buffer: Arc<Mutex<LogBuffer>>,

    prefix: Option<String>,
}

impl Sink {
    pub(crate) fn application(buffer: &Arc<Mutex<LogBuffer>>) -> Self {
        Self {
            buffer: Arc::clone(buffer),
            prefix: None,
        }
    }

    pub(crate) fn named(buffer: &Arc<Mutex<LogBuffer>>, name: &str) -> Self {
        Self {
            buffer: Arc::clone(buffer),
            prefix: Some(name.to_owned()),
        }
    }

    // Writes a line of the agent's own about the process.
    pub(crate) fn note(&self, message: &str) {
        let line = match &self.prefix {
            Some(prefix) => format!("[{prefix}] {message}\n"),
            None => format!("{message}\n"),
        };
        lock(&self.buffer).append(line.as_bytes());
    }
}

// Splits a prefixed process's output into whole lines, so that lines from
// processes that write at once stay apart in the log.
struct Lines {
    prefix: Vec<u8>,

    pending: Vec<u8>,
}

impl Lines {
    fn new(prefix: &str) -> Self {
        Self {
            prefix: format!("[{prefix}] ").into_bytes(),
            pending: Vec::new(),
        }
    }

    fn push(&mut self, bytes: &[u8], buffer: &Mutex<LogBuffer>) {
        self.pending.extend_from_slice(bytes);
        while let Some(end) = self.line_end() {
            let line: Vec<u8> = self.pending.drain(..=end).collect();
            self.write(&line, buffer);
        }
    }

    // Where the first whole line ends; a line longer than a log chunk is cut.
    fn line_end(&self) -> Option<usize> {
        let newline = self.pending.iter().position(|&byte| byte == b'\n');
        let full = self.pending.len() >= MAX_LOG_CHUNK;
        newline.or_else(|| full.then_some(MAX_LOG_CHUNK - 1))
    }

    fn finish(&mut self, buffer: &Mutex<LogBuffer>) {
        if !self.pending.is_empty() {
            let mut line = mem::take(&mut self.pending);
            line.push(b'\n');
            self.write(&line, buffer);
        }
    }

    fn write(&self, line: &[u8], buffer: &Mutex<LogBuffer>) {
        let mut buffer = lock(buffer);
        buffer.append(&self.prefix);
        buffer.append(line);
    }
}

impl LogBuffer {
    fn append(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.bytes.len() == LOG_RETENTION_BYTES {
                self.bytes.pop_front();
            }

            self.bytes.push_back(byte);
        }

        self.end += len_u64(bytes.len());
    }

    pub(crate) fn read(&self, requested: u64) -> Result<GuestResult> {
        let start = self.end - len_u64(self.bytes.len());
        let offset = requested.clamp(start, self.end);
        let bytes: Vec<_> = self
            .bytes
            .iter()
            .skip(to_usize(offset - start, "log offset")?)
            .take(MAX_LOG_CHUNK)
            .copied()
            .collect();
        Ok(GuestResult::Logs {
            offset,
            next: offset + len_u64(bytes.len()),
            truncated: requested < start,
            bytes,
        })
    }
}

// A command for `argv` with only `PATH` in its environment.
pub(crate) fn command(argv: &[String]) -> Command {
    let mut command = Command::new(&argv[0]);
    command.args(&argv[1..]).env_clear().env("PATH", PATH);
    command
}

// What a child needs to enter the application's namespace as the launch
// identity, prepared before fork so that `enter` neither allocates nor locks.
pub(crate) struct Confinement {
    namespace: Option<BorrowedFd<'static>>,

    identity: Identity,

    // On the host the namespace maps only root, and the kernel refuses
    // `setgroups` in it, so the process keeps the agent's credentials.
    switch: bool,

    // Under gVisor the agent holds `CAP_SYS_ADMIN` only to mount datasets;
    // its processes run without it, as in a container.
    drop_admin: bool,

    directory: CString,
}

impl Confinement {
    pub(crate) fn create(context: &LaunchContext) -> Result<Self> {
        let host = platform::current() == Platform::Host;
        if host && (!context.identity.uid.is_root() || !context.identity.gid.is_root()) {
            return Err(Error::invalid(
                "the host runtime maps only root into its namespace; run the process as user 0",
            ));
        }

        Ok(Self {
            namespace: namespace::application(),
            identity: context.identity.clone(),
            switch: !host,
            drop_admin: platform::current() == Platform::Gvisor,
            directory: CString::new(context.settings.working_directory.as_str()).map_err(
                |error| Error::invalid("working directory contains NUL").with_source(error),
            )?,
        })
    }

    // Runs in the forked child. The working directory is resolved after
    // dropping privileges, inside the application root.
    pub(crate) fn enter(&self) -> io::Result<()> {
        if self.drop_admin {
            remove_capability_from_bounding_set(CapabilitySet::SYS_ADMIN)?;
            let mut sets = capabilities(None)?;
            sets.effective.remove(CapabilitySet::SYS_ADMIN);
            sets.permitted.remove(CapabilitySet::SYS_ADMIN);
            sets.inheritable.remove(CapabilitySet::SYS_ADMIN);
            set_capabilities(None, sets)?;
        }

        // It also moves the child to the root of that namespace.
        match self.namespace {
            Some(namespace) => {
                move_into_link_name_space(namespace, Some(LinkNameSpaceType::Mount))?;
            }
            None => chdir(c"/")?,
        }

        if self.switch {
            // The forked child has one thread, so its credentials are the
            // process's.
            set_thread_groups(&self.identity.groups)?;
            set_thread_gid(self.identity.gid)?;
            set_thread_uid(self.identity.uid)?;
        }

        chdir(self.directory.as_c_str())?;
        Ok(())
    }
}

pub(crate) fn validate_command(argv: &[String], env: &BTreeMap<String, String>) -> Result<()> {
    if argv.first().is_none_or(String::is_empty) {
        return Err(Error::invalid("command requires an executable"));
    }

    validate_process_input(argv, env)?;
    Ok(())
}

#[expect(
    unsafe_code,
    reason = "pre_exec changes the child namespace, credentials, and directory with allocation-free syscall wrappers"
)]
pub(crate) fn spawn(
    argv: &[String],
    context: &LaunchContext,
    logs: Option<Sink>,
) -> Result<Process> {
    let mut command = command(argv);
    command
        .envs(&context.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let confinement = Confinement::create(context)?;
    // SAFETY: `Confinement` is prepared before fork, and `enter` performs only
    // syscall wrappers without allocation or locks.
    unsafe {
        command.pre_exec(move || confinement.enter());
    }

    let mut child = command.spawn()?;
    let pid = Pid::from_child(&child);
    let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
        return Err(Error::internal("missing child output pipes"));
    };
    let output = Arc::new(Mutex::new(Output::default()));
    // One PID-1 event loop owns all reaping, including orphaned grandchildren.
    drop(child);
    let captured = capture(stdout, false, Arc::clone(&output), logs.clone())
        .and_then(|()| capture(stderr, true, Arc::clone(&output), logs));
    if let Err(error) = captured {
        let _ = kill_process_group(pid, Signal::KILL);
        return Err(error.into());
    }
    Ok(Process {
        pid,
        outcome: None,
        output,
    })
}

fn capture(
    mut reader: impl Read + Send + 'static,
    stderr: bool,
    output: Arc<Mutex<Output>>,
    logs: Option<Sink>,
) -> io::Result<()> {
    thread::Builder::new()
        .name("output".into())
        .spawn(move || {
            let mut buffer = [0; CAPTURE_BUFFER_BYTES];
            let mut lines = logs
                .as_ref()
                .and_then(|sink| sink.prefix.as_deref())
                .map(Lines::new);
            loop {
                let bytes = match reader.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => &buffer[..count],
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                };
                if let Some(sink) = &logs {
                    match &mut lines {
                        Some(lines) => lines.push(bytes, &sink.buffer),
                        None => lock(&sink.buffer).append(bytes),
                    }
                }

                let mut output = lock(&output);
                let target = if stderr {
                    &mut output.stderr
                } else {
                    &mut output.stdout
                };
                let keep = bytes
                    .len()
                    .min(MAX_EXEC_OUTPUT.saturating_sub(target.len()));
                target.extend_from_slice(&bytes[..keep]);
                output.truncated |= keep < bytes.len();
            }

            if let (Some(lines), Some(sink)) = (&mut lines, &logs) {
                lines.finish(&sink.buffer);
            }

            lock(&output).drained += 1;
        })?;
    Ok(())
}
