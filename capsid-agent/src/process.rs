use std::{
    collections::{BTreeMap, VecDeque},
    ffi::{CStr, CString},
    io::{self, Read},
    os::unix::process::CommandExt,
    process::{Child, Command, Stdio},
    sync::{Arc, Mutex},
    thread,
};

use capsid_guest::{Error, Result};
use capsid_protocol::{
    ExecState, ExitOutcome, GuestResult, LOG_RETENTION_BYTES, MAX_EXEC_OUTPUT, MAX_LOG_CHUNK,
    ProcessSettings, boot::Platform, validate_process_input,
};
use nix::unistd::{Pid, chdir, chroot, setgid, setgroups, setuid};

use crate::{identity::Identity, platform};

pub(crate) fn child_pid(child: &Child) -> Result<Pid> {
    i32::try_from(child.id())
        .map(Pid::from_raw)
        .map_err(|_| Error::Corrupt("child PID out of range"))
}

const CAPTURE_BUFFER_BYTES: usize = 4096;

const PATH: &str = "/bin:/usr/bin";

pub(crate) struct LaunchContext {
    pub identity: Identity,
    pub settings: ProcessSettings,
    pub env: BTreeMap<String, String>,
}

#[derive(Default)]
struct Output {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    truncated: bool,
    drained: usize,
}

pub(crate) struct Process {
    pub pid: Pid,
    pub outcome: Option<ExitOutcome>,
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
        let output = capsid_guest::lock(&self.output);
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

impl LogBuffer {
    fn append(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if self.bytes.len() == LOG_RETENTION_BYTES {
                self.bytes.pop_front();
            }

            self.bytes.push_back(byte);
        }

        self.end += bytes.len() as u64;
    }

    pub(crate) fn read(&self, requested: u64) -> GuestResult {
        let start = self.end - self.bytes.len() as u64;
        let offset = requested.clamp(start, self.end);
        let bytes: Vec<_> = self
            .bytes
            .iter()
            .skip((offset - start) as usize)
            .take(MAX_LOG_CHUNK)
            .copied()
            .collect();
        GuestResult::Logs {
            offset,
            next_offset: offset + bytes.len() as u64,
            truncated: requested < start,
            bytes,
        }
    }
}

// A command for `argv` with only `PATH` in its environment.
pub(crate) fn command(argv: &[String]) -> Command {
    let mut command = Command::new(&argv[0]);
    command.args(&argv[1..]).env_clear().env("PATH", PATH);
    command
}

// What a child needs to enter the application root as the launch identity,
// prepared before fork so that `enter` neither allocates nor locks.
pub(crate) struct Confinement {
    root: &'static CStr,
    identity: Identity,
    // On the host the namespace maps only root, and the kernel refuses
    // `setgroups` in it, so the process keeps the agent's credentials.
    switch: bool,
    directory: CString,
}

impl Confinement {
    pub(crate) fn create(context: &LaunchContext) -> Result<Self> {
        let host = platform::current() == Platform::Host;
        if host && (!context.identity.uid.is_root() || context.identity.gid.as_raw() != 0) {
            return Err(Error::Invalid(
                "the host runtime maps only root into its namespace; run the process as user 0",
            ));
        }

        Ok(Self {
            root: platform::application_root_c(),
            identity: context.identity.clone(),
            switch: !host,
            directory: CString::new(context.settings.working_directory.as_str())
                .map_err(|_| Error::Invalid("working directory contains NUL"))?,
        })
    }

    // Runs in the forked child. The working directory is resolved after
    // dropping privileges, inside the application root.
    pub(crate) fn enter(&self) -> io::Result<()> {
        chroot(self.root)?;
        chdir(c"/")?;
        if self.switch {
            setgroups(&self.identity.groups)?;
            setgid(self.identity.gid)?;
            setuid(self.identity.uid)?;
        }

        chdir(self.directory.as_c_str())?;
        Ok(())
    }
}

pub(crate) fn validate_command(argv: &[String], env: &BTreeMap<String, String>) -> Result<()> {
    if argv.first().is_none_or(String::is_empty) {
        return Err(Error::Invalid("command requires an executable"));
    }

    validate_process_input(argv, env)?;
    Ok(())
}

#[expect(
    unsafe_code,
    reason = "pre_exec changes the child root, credentials, and directory with allocation-free syscall wrappers"
)]
pub(crate) fn spawn(
    argv: &[String],
    context: &LaunchContext,
    logs: Option<Arc<Mutex<LogBuffer>>>,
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
    let pid = child_pid(&child)?;
    let (Some(stdout), Some(stderr)) = (child.stdout.take(), child.stderr.take()) else {
        return Err(Error::Internal("missing child output pipes"));
    };
    let output = Arc::new(Mutex::new(Output::default()));
    capture(stdout, false, Arc::clone(&output), logs.clone());
    capture(stderr, true, Arc::clone(&output), logs);
    // One PID-1 event loop owns all reaping, including orphaned grandchildren.
    drop(child);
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
    logs: Option<Arc<Mutex<LogBuffer>>>,
) {
    thread::spawn(move || {
        let mut buffer = [0; CAPTURE_BUFFER_BYTES];
        loop {
            let bytes = match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => &buffer[..count],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            };
            if let Some(logs) = &logs {
                capsid_guest::lock(logs).append(bytes);
            }

            let mut output = capsid_guest::lock(&output);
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

        capsid_guest::lock(&output).drained += 1;
    });
}
