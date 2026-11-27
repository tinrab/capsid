use std::{
    collections::{BTreeMap, VecDeque},
    ffi::CString,
    io::{self, Read},
    os::unix::process::CommandExt,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
};

use cell_guest::{Error, Result};
use cell_protocol::{
    ExecState, ExitOutcome, GuestResult, LOG_RETENTION_BYTES, MAX_EXEC_OUTPUT, MAX_LOG_CHUNK,
    ProcessSettings,
};
use nix::unistd::{Pid, chdir, chroot, setgid, setgroups, setuid};

use crate::{identity::Identity, platform};

const MAX_ARGUMENTS: usize = 128;

const MAX_ARGUMENT_BYTES: usize = 4096;

const MAX_ENVIRONMENT: usize = 128;

const MAX_ENVIRONMENT_NAME_BYTES: usize = 128;

const CAPTURE_BUFFER_BYTES: usize = 4096;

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
    pub(crate) fn is_running(&self) -> bool {
        self.outcome.is_none()
    }

    pub(crate) fn state(&self) -> Result<ExecState> {
        let output = cell_guest::lock(&self.output, "process output")?;
        match (self.outcome, output.drained) {
            (Some(outcome), 2) => Ok(ExecState::Exited {
                outcome,
                stdout: output.stdout.clone(),
                stderr: output.stderr.clone(),
                truncated: output.truncated,
            }),
            _ => Ok(ExecState::Running),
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

pub(crate) fn validate_command(argv: &[String], env: &BTreeMap<String, String>) -> Result<()> {
    if argv.is_empty() || argv.len() > MAX_ARGUMENTS || argv[0].is_empty() {
        return Err(Error::Invalid(
            "command requires an executable and at most 128 arguments",
        ));
    }

    if argv
        .iter()
        .any(|arg| arg.len() > MAX_ARGUMENT_BYTES || arg.contains('\0'))
    {
        return Err(Error::Invalid(
            "argument contains NUL or exceeds 4096 bytes",
        ));
    }

    if env.len() > MAX_ENVIRONMENT
        || env.iter().any(|(key, value)| {
            key.is_empty()
                || key.len() > MAX_ENVIRONMENT_NAME_BYTES
                || key.contains(['\0', '='])
                || value.len() > MAX_ARGUMENT_BYTES
                || value.contains('\0')
        })
    {
        return Err(Error::Invalid("invalid environment name or value"));
    }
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
    let mut command = Command::new(&argv[0]);
    command
        .args(&argv[1..])
        .env_clear()
        .env("PATH", "/bin:/usr/bin")
        .envs(&context.env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let identity = context.identity.clone();
    let directory = CString::new(context.settings.working_directory.as_str())
        .map_err(|_| Error::Invalid("working directory contains NUL"))?;
    let root = platform::application_root_c();
    // SAFETY: credentials, supplementary groups, and C strings are prepared before
    // fork. The closure performs only syscall wrappers without allocation or locks.
    // Directory access is checked after dropping privileges inside the child root.
    unsafe {
        command.pre_exec(move || {
            chroot(root)?;
            chdir(c"/")?;
            setgroups(&identity.groups)?;
            setgid(identity.gid)?;
            setuid(identity.uid)?;
            chdir(directory.as_c_str())?;
            Ok(())
        });
    }

    let mut child = command.spawn()?;
    let pid = Pid::from_raw(
        i32::try_from(child.id()).map_err(|_| Error::Corrupt("child PID out of range"))?,
    );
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
            if let Some(logs) = &logs
                && let Ok(mut logs) = logs.lock()
            {
                logs.append(bytes);
            }
            if let Ok(mut output) = output.lock() {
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
        }
        if let Ok(mut output) = output.lock() {
            output.drained += 1;
        }
    });
}
