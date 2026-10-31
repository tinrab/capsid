//! Guest-owned command I/O. Attachments borrow bounded buffers, never PTY FDs.

use std::{
    collections::{BTreeMap, VecDeque},
    ffi::CString,
    fs::File,
    io::{self, Read, Write},
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use cell_protocol::{
    ExitOutcome,
    forwarding::{Connections, Handshake},
    read_frame,
    session::{self, Attach, BUFFER_BYTES, CHUNK, Decoder, Event, Input, Options, Rejection, Size},
    write_frame,
};
use nix::{
    sys::signal::{Signal, killpg},
    unistd::{Pid, chdir, chroot, setgid, setgroups, setsid, setuid},
};
use rustix::{
    fs::{Mode, OFlags, fcntl_getfl, fcntl_setfl},
    io::Errno,
    pty::{self, OpenptFlags},
    termios::{self, Winsize},
};

use crate::{LaunchContext, platform, transport::Transport};

pub(crate) type Registry = Arc<Mutex<BTreeMap<String, Arc<Mutex<State>>>>>;

struct Chunk {
    offset: u64,
    stderr: bool,
    bytes: Vec<u8>,
}

struct Pending {
    bytes: Vec<u8>,
    written: usize,
    next: u64,
    terminal: bool,
}

pub(crate) struct State {
    options: Options,
    attached: bool,
    initial_attachment_deadline: Option<Instant>,
    sent: u64,
    output: VecDeque<Chunk>,
    retained: usize,
    next: u64,
    input: VecDeque<u8>,
    eof: bool,
    resize: Option<Size>,
    signals: VecDeque<Signal>,
    outcome: Option<ExitOutcome>,
    drained: bool,
    failure: Option<String>,
}

impl State {
    fn capture_available(&mut self) -> bool {
        while self.retained > BUFFER_BYTES - CHUNK || self.output.len() >= 64 {
            let Some(first) = self.output.front() else {
                break;
            };
            let preserving_initial = self
                .initial_attachment_deadline
                .is_some_and(|deadline| Instant::now() < deadline);
            if (self.attached || preserving_initial)
                && first.offset + first.bytes.len() as u64 > self.sent
            {
                return false;
            }
            if let Some(first) = self.output.pop_front() {
                self.retained -= first.bytes.len();
            }
        }
        true
    }
    fn append(&mut self, bytes: &[u8], stderr: bool) -> io::Result<()> {
        let offset = self.next;
        self.next = self
            .next
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| io::Error::other("session output offset exhausted"))?;
        self.output.push_back(Chunk {
            offset,
            stderr,
            bytes: bytes.to_vec(),
        });
        self.retained += bytes.len();
        // Bound metadata too, even for alternating one-byte stdout/stderr reads.
        while self.retained > BUFFER_BYTES || self.output.len() > 64 {
            if let Some(old) = self.output.pop_front() {
                self.retained -= old.bytes.len();
            }
        }
        Ok(())
    }

    fn event(&self, offset: u64) -> Option<Event> {
        let first = self.output.front().map_or(self.next, |chunk| chunk.offset);
        if offset < first {
            return Some(Event::Gap { offset: first });
        }
        for chunk in &self.output {
            if offset < chunk.offset + chunk.bytes.len() as u64 {
                let start = (offset - chunk.offset) as usize;
                return Some(Event::Data {
                    offset,
                    stderr: chunk.stderr,
                    bytes: chunk.bytes[start..].to_vec(),
                });
            }
        }
        if let Some(message) = &self.failure {
            return Some(Event::Error {
                message: message.clone(),
            });
        }
        self.outcome
            .filter(|_| self.drained)
            .map(|outcome| Event::Exit { outcome })
    }
}

/// Only the PID-1 loop owns process reaping and the command's descriptors.
pub(crate) struct Session {
    pub pid: Pid,
    state: Arc<Mutex<State>>,
    input: Option<File>,
    output: Vec<(File, bool)>,
}

impl Session {
    pub fn shared(&self) -> Arc<Mutex<State>> {
        Arc::clone(&self.state)
    }

    pub fn active(&self) -> io::Result<bool> {
        let state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("session state lock poisoned"))?;
        Ok(state.outcome.is_none() || !state.drained)
    }

    pub fn exited(&mut self, outcome: ExitOutcome) -> io::Result<bool> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("session state lock poisoned"))?;
        if state.outcome.is_some() {
            return Ok(false);
        }
        state.outcome = Some(outcome);
        Ok(true)
    }

    pub fn tick(&mut self) -> io::Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| io::Error::other("session state lock poisoned"))?;
        if state.outcome.is_none() {
            if let Some(size) = state.resize.take()
                && let Some(master) = &self.input
                && let Err(error) = termios::tcsetwinsize(master, winsize(size))
            {
                state.failure = Some(format!("terminal resize failed: {error}"));
            }
            let tty = state.options.tty;
            for signal in state.signals.drain(..) {
                // Only an unreaped leader's group can be signalled, avoiding PID reuse.
                let group = if let Some(master) = self.input.as_ref().filter(|_| tty) {
                    termios::tcgetpgrp(master)
                        .ok()
                        .map(|pid| Pid::from_raw(pid.as_raw_nonzero().get()))
                } else {
                    Some(self.pid)
                };
                if let Some(group) = group {
                    let _ = killpg(group, signal);
                }
            }
            if let Some(input) = &mut self.input {
                let bytes = state.input.make_contiguous();
                if !bytes.is_empty() {
                    match input.write(&bytes[..bytes.len().min(CHUNK)]) {
                        Ok(count) => {
                            state.input.drain(..count);
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) => {}
                        Err(error) if matches!(error.raw_os_error(), Some(5 | 32)) => {
                            state.input.clear();
                            state.eof = true;
                        }
                        Err(error) => {
                            state.failure = Some(format!("command input failed: {error}"));
                            state.input.clear();
                            state.eof = true;
                            self.input.take();
                        }
                    }
                }
            }
        } else {
            state.input.clear();
        }
        if state.eof && state.input.is_empty() && !state.options.tty {
            self.input.take();
        }
        let mut bytes = [0; CHUNK];
        let mut failed = None;
        self.output.retain_mut(|(output, stderr)| {
            // Bounded work per command keeps management and other sessions responsive.
            for _ in 0..16 {
                if !state.capture_available() {
                    break;
                }
                match output.read(&mut bytes) {
                    Ok(0) => return false,
                    Ok(count) => {
                        if let Err(error) = state.append(&bytes[..count], *stderr) {
                            failed = Some(error);
                            return false;
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if state.options.tty && error.raw_os_error() == Some(5) => {
                        return false;
                    }
                    Err(error) => {
                        failed = Some(error);
                        return false;
                    }
                }
            }
            true
        });
        state.drained = self.output.is_empty();
        if state.drained && state.outcome.is_some() {
            self.input.take();
        }
        if let Some(error) = failed {
            state.failure = Some(format!("command I/O failed: {error}"));
        }
        Ok(())
    }
}

fn nonblocking(file: &File) -> io::Result<()> {
    fcntl_setfl(file, fcntl_getfl(file)? | OFlags::NONBLOCK)?;
    Ok(())
}

fn winsize(size: Size) -> Winsize {
    Winsize {
        ws_row: size.rows,
        ws_col: size.columns,
        ws_xpixel: 0,
        ws_ypixel: 0,
    }
}

#[expect(
    unsafe_code,
    reason = "pre_exec uses only prepared values and async-signal-safe syscalls"
)]
pub(crate) fn spawn(
    argv: &[String],
    context: &LaunchContext,
    options: Options,
    initial_size: Option<Size>,
) -> io::Result<Session> {
    if let Some(size) = initial_size {
        size.validate()?;
    }
    let mut command = Command::new(&argv[0]);
    command
        .args(&argv[1..])
        .env_clear()
        .env("PATH", "/bin:/usr/bin");
    if options.tty {
        command.env("TERM", "xterm-256color");
    }
    command.envs(&context.env);
    let (input, output) = if options.tty {
        let master = File::from(pty::openpt(
            OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC,
        )?);
        pty::grantpt(&master)?;
        pty::unlockpt(&master)?;
        let slave = File::from(
            match pty::ioctl_tiocgptpeer(
                &master,
                OpenptFlags::RDWR | OpenptFlags::NOCTTY | OpenptFlags::CLOEXEC,
            ) {
                Ok(slave) => slave,
                // Workaround: gVisor does not implement TIOCGPTPEER. Opening the
                // peer by name is the older interface; inside the sandbox nothing
                // can mount over its /dev/pts between the two calls.
                Err(Errno::NOTTY) => rustix::fs::open(
                    pty::ptsname(&master, Vec::new())?.as_c_str(),
                    OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
                    Mode::empty(),
                )?,
                Err(error) => return Err(error.into()),
            },
        );
        // Grant the image user access to its terminal without exposing other PTYs.
        rustix::fs::fchown(
            &slave,
            Some(rustix::fs::Uid::from_raw(context.identity.uid.as_raw())),
            Some(rustix::fs::Gid::from_raw(context.identity.gid.as_raw())),
        )?;
        termios::tcsetwinsize(
            &master,
            winsize(initial_size.unwrap_or(Size {
                rows: 24,
                columns: 80,
            })),
        )?;
        command
            .stdin(Stdio::from(slave.try_clone()?))
            .stdout(Stdio::from(slave.try_clone()?))
            .stderr(Stdio::from(slave));
        (Some(master.try_clone()?), vec![(master, false)])
    } else {
        let input = if options.stdin {
            let (read, write) = rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
            command.stdin(Stdio::from(read));
            Some(File::from(write))
        } else {
            command.stdin(Stdio::null());
            None
        };
        let (stdout_read, stdout_write) =
            rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
        let (stderr_read, stderr_write) =
            rustix::pipe::pipe_with(rustix::pipe::PipeFlags::CLOEXEC)?;
        command
            .stdout(Stdio::from(stdout_write))
            .stderr(Stdio::from(stderr_write));
        (
            input,
            vec![
                (File::from(stdout_read), false),
                (File::from(stderr_read), true),
            ],
        )
    };
    // Finish all fallible descriptor setup before the executable can run.
    for file in input.iter().chain(output.iter().map(|(file, _)| file)) {
        nonblocking(file)?;
    }
    let identity = context.identity.clone();
    let directory =
        CString::new(context.settings.working_directory.as_str()).map_err(io::Error::other)?;
    let stdin = io::stdin();
    let root = platform::application_root_c();
    // SAFETY: all memory and handles are prepared before fork. No allocation,
    // locking, or guest-controlled path resolution happens in the parent root.
    unsafe {
        command.pre_exec(move || {
            setsid()?;
            if options.tty {
                rustix::process::ioctl_tiocsctty(&stdin)?;
            }
            chroot(root)?;
            chdir(c"/")?;
            setgroups(&identity.groups)?;
            setgid(identity.gid)?;
            setuid(identity.uid)?;
            chdir(directory.as_c_str())?;
            Ok(())
        });
    }
    let child = command.spawn()?;
    // Linux PIDs are positive pid_t values, including std::process::Child IDs.
    let pid = Pid::from_raw(child.id() as i32);
    // PID 1 records the leader before its next reap, independently of attachments.
    drop(child);
    Ok(Session {
        pid,
        input,
        output,
        state: Arc::new(Mutex::new(State {
            options,
            attached: false,
            initial_attachment_deadline: Some(Instant::now() + Duration::from_secs(30)),
            sent: 0,
            output: VecDeque::new(),
            retained: 0,
            next: 0,
            input: VecDeque::new(),
            eof: !options.stdin,
            resize: None,
            signals: VecDeque::new(),
            outcome: None,
            drained: false,
            failure: None,
        })),
    })
}

struct Attachment(Arc<Mutex<State>>);
impl Drop for Attachment {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.lock() {
            state.attached = false;
        }
    }
}

fn attach(
    mut wire: Handshake,
    request: Attach,
    registry: &Registry,
    attempt: &str,
    stop: &AtomicBool,
) -> io::Result<()> {
    let state = if request.version == session::VERSION && request.attempt_id == attempt {
        registry
            .lock()
            .map_err(|_| io::Error::other("session state lock poisoned"))?
            .get(&request.exec_id)
            .cloned()
    } else {
        None
    };
    let Some(state) = state else {
        return write_frame(
            &mut wire,
            &Event::Rejected {
                reason: Rejection::Unknown,
            },
        );
    };
    let rejection = {
        let mut state = state
            .lock()
            .map_err(|_| io::Error::other("session state lock poisoned"))?;
        if state.attached {
            Some(Rejection::Busy)
        } else if request.offset > state.next {
            Some(Rejection::OffsetAhead)
        } else {
            state.attached = true;
            state.initial_attachment_deadline = None;
            state.sent = request.offset;
            None
        }
    };
    if let Some(reason) = rejection {
        return write_frame(&mut wire, &Event::Rejected { reason });
    }
    let _attachment = Attachment(Arc::clone(&state));
    write_frame(&mut wire, &Event::Attached)?;
    let mut socket = wire.into_socket();
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    socket.set_nonblocking(true)?;
    let mut decoder = Decoder::default();
    let mut offset = request.offset;
    let mut pending: Option<Pending> = None;
    let mut terminal_sent = false;
    while !stop.load(Ordering::Acquire) {
        let mut progress = false;
        let mut descriptor = [rustix::event::PollFd::new(
            &socket,
            rustix::event::PollFlags::RDHUP,
        )];
        rustix::event::poll(
            &mut descriptor,
            Some(&rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )?;
        if descriptor[0]
            .revents()
            .intersects(rustix::event::PollFlags::RDHUP | rustix::event::PollFlags::HUP)
        {
            return Ok(());
        }
        // Leave bytes in the transport when the command cannot accept more input.
        let can_read = {
            let state = state
                .lock()
                .map_err(|_| io::Error::other("session state lock poisoned"))?;
            state.input.len() <= BUFFER_BYTES - CHUNK && state.signals.len() < 16
        };
        if can_read && let Some(input) = decoder.read::<Input>(&mut socket)? {
            progress = true;
            let mut state = state
                .lock()
                .map_err(|_| io::Error::other("session state lock poisoned"))?;
            match input {
                Input::Data { bytes }
                    if bytes.len() <= CHUNK && state.options.stdin && !state.eof =>
                {
                    if state.outcome.is_none() {
                        state.input.extend(bytes);
                    }
                }
                Input::Resize { size } if state.options.tty => {
                    size.validate()?;
                    state.resize = Some(size);
                }
                Input::Eof if !state.options.tty => state.eof = true,
                Input::Signal { signal } if matches!(signal, 1 | 2 | 3 | 15) => {
                    if state.outcome.is_none() {
                        state
                            .signals
                            .push_back(Signal::try_from(signal).map_err(io::Error::other)?);
                    }
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "invalid input for this command",
                    ));
                }
            }
        }
        let event = if pending.is_none() && !terminal_sent {
            state
                .lock()
                .map_err(|_| io::Error::other("session state lock poisoned"))?
                .event(offset)
        } else {
            None
        };
        if let Some(event) = event {
            let next = match &event {
                Event::Data { offset, bytes, .. } => *offset + bytes.len() as u64,
                Event::Gap { offset } => *offset,
                _ => offset,
            };
            let terminal = matches!(&event, Event::Exit { .. } | Event::Error { .. });
            let mut bytes = Vec::new();
            write_frame(&mut bytes, &event)?;
            pending = Some(Pending {
                bytes,
                written: 0,
                next,
                terminal,
            });
        }
        if let Some(frame) = &mut pending {
            match socket.write(&frame.bytes[frame.written..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(count) => {
                    progress = true;
                    frame.written += count;
                    if frame.written == frame.bytes.len() {
                        offset = frame.next;
                        terminal_sent = frame.terminal;
                        state
                            .lock()
                            .map_err(|_| io::Error::other("session state lock poisoned"))?
                            .sent = offset;
                        pending = None;
                    }
                }
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        if !progress {
            thread::sleep(Duration::from_millis(10));
        }
    }
    Ok(())
}

pub(crate) struct Service {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Service {
    pub fn start(transport: &Transport, registry: Registry, attempt: String) -> io::Result<Self> {
        let listener = transport.listen(session::PORT)?;
        listener.set_nonblocking(true)?;
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let worker = thread::Builder::new()
            .name("exec-attachments".into())
            .stack_size(256 * 1024)
            .spawn(move || {
                let mut connections = Connections::default();
                while !stopping.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok(stream) => {
                            let registry = Arc::clone(&registry);
                            let attempt = attempt.clone();
                            connections.spawn(move |stop| {
                                let mut wire =
                                    Handshake::new(stream.as_fd().try_clone_to_owned()?.into());
                                let request: Attach = read_frame(&mut wire)?;
                                attach(wire, request, &registry, &attempt, &stop)
                            })?;
                        }
                        Err(error)
                            if matches!(
                                error.kind(),
                                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                            ) =>
                        {
                            thread::sleep(Duration::from_millis(10))
                        }
                        Err(error) => return Err(error),
                    }
                }
                Ok(())
            })?;
        Ok(Self {
            stop,
            worker: Some(worker),
        })
    }
    pub fn check(&mut self) -> io::Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
        {
            return match self
                .worker
                .take()
                .ok_or_else(|| io::Error::other("missing session service"))?
                .join()
            {
                Ok(Err(error)) => Err(error),
                _ => Err(io::Error::other("session service stopped unexpectedly")),
            };
        }
        Ok(())
    }
}
impl Drop for Service {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_state() -> State {
        State {
            options: Options {
                tty: false,
                stdin: true,
            },
            attached: false,
            initial_attachment_deadline: None,
            sent: 0,
            output: VecDeque::new(),
            retained: 0,
            next: 0,
            input: VecDeque::new(),
            eof: false,
            resize: None,
            signals: VecDeque::new(),
            outcome: None,
            drained: false,
            failure: None,
        }
    }

    #[test]
    fn tiny_output_bounds_metadata_and_backpressure_preserves_unsent_bytes() -> io::Result<()> {
        let mut state = empty_state();
        for index in 0..100_000 {
            state.append(b"x", index % 2 == 0)?;
        }
        assert_eq!((state.output.len(), state.retained), (64, 64));
        assert!(matches!(
            state.event(0),
            Some(Event::Gap { offset: 99_936 })
        ));
        state.attached = true;
        state.sent = 99_936;
        assert!(!state.capture_available());
        assert_eq!(state.retained, 64);
        state.sent += 1;
        assert!(state.capture_available());
        assert_eq!(state.retained, 63);
        assert!(
            matches!(state.event(99_937), Some(Event::Data { offset: 99_937, bytes, .. }) if bytes == b"x")
        );
        Ok(())
    }

    #[test]
    fn a_reused_pid_cannot_overwrite_a_retained_exit_result() -> io::Result<()> {
        let mut previous = Session {
            pid: Pid::from_raw(42),
            state: Arc::new(Mutex::new(empty_state())),
            input: None,
            output: Vec::new(),
        };
        assert!(previous.exited(ExitOutcome::Code(7))?);
        let mut current = Session {
            pid: previous.pid,
            state: Arc::new(Mutex::new(empty_state())),
            input: None,
            output: Vec::new(),
        };
        assert!(!previous.exited(ExitOutcome::Signal(15))?);
        assert!(current.exited(ExitOutcome::Signal(15))?);
        assert_eq!(
            previous
                .shared()
                .lock()
                .map_err(|_| io::Error::other("poisoned test state"))?
                .outcome,
            Some(ExitOutcome::Code(7))
        );
        Ok(())
    }
}
