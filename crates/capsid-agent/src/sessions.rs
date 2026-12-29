use std::{
    collections::{BTreeMap, VecDeque},
    fs::File,
    io::{self, Read, Write},
    os::{fd::AsFd, unix::process::CommandExt},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use capsid_core::{len_u64, sync::lock};
use capsid_guest::{
    Error, Result, Server,
    files::{nonblocking, not_ready},
    transport::Transport,
};
use capsid_protocol::{
    AttemptId, ExitOutcome, FrameDecoder, ports, read_frame, reason,
    session::{
        Attach, BUFFER_BYTES, CHUNK, Event, Input, MAX_READ, Options, Output, Rejection, Size,
    },
    write_frame,
};
use capsid_relay::{Handshake, StopFlag};
use rustix::{
    event::{self, PollFlags, Timespec},
    fs::{self, Mode, OFlags},
    io::Errno,
    pipe::{self, PipeFlags},
    process::{self, Pid, Signal, kill_process_group},
    pty::{self, OpenptFlags},
    termios::{self, Winsize},
};

use crate::{
    conversion::to_usize,
    process::{Confinement, LaunchContext, command, to_signal},
};

const ATTACHMENT_TIMEOUT: Duration = Duration::from_secs(30);

const ATTACHMENT_INTERVAL: Duration = Duration::from_millis(10);

// How long a command that outlasted its time limit has after SIGTERM.
const TERM_GRACE: Duration = Duration::from_secs(10);

const MAX_OUTPUT_CHUNKS: usize = 1024;

// An attachment reads no further input while this many signals wait.
const MAX_QUEUED_SIGNALS: usize = 16;

const MAX_READS_PER_TICK: usize = 16;

type SharedState = Arc<Mutex<State>>;

// Attachment threads hold one session's state while the agent keeps ticking
// the others, so each session has its own lock behind the map lock.
#[derive(Clone, Default)]
pub(crate) struct Registry(Arc<Mutex<BTreeMap<String, SharedState>>>);

impl Registry {
    pub(crate) fn insert(&self, exec_id: String, session: &Session) {
        lock(&self.0).insert(exec_id, session.shared());
    }

    pub(crate) fn remove(&self, exec_id: &str) {
        lock(&self.0).remove(exec_id);
    }

    fn get(&self, exec_id: &str) -> Option<SharedState> {
        lock(&self.0).get(exec_id).cloned()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stream {
    Stdout,
    Stderr,
}

struct Chunk {
    offset: u64,

    stream: Stream,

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

    // When the command's time is up, and then when its grace is.
    limit: Option<Instant>,

    timed_out: bool,

    outcome: Option<ExitOutcome>,

    drained: bool,

    failure: Option<String>,
}

impl State {
    fn new(options: Options) -> Self {
        Self {
            options,
            attached: false,
            initial_attachment_deadline: Some(Instant::now() + ATTACHMENT_TIMEOUT),
            sent: 0,
            output: VecDeque::new(),
            retained: 0,
            next: 0,
            input: VecDeque::new(),
            eof: !options.stdin,
            resize: None,
            signals: VecDeque::new(),
            limit: options
                .timeout_ms
                .and_then(|timeout| Instant::now().checked_add(Duration::from_millis(timeout))),
            timed_out: false,
            outcome: None,
            drained: false,
            failure: None,
        }
    }

    fn apply(&mut self, input: Input) -> Result<()> {
        match input {
            Input::Data { bytes } if bytes.len() <= CHUNK && self.options.stdin && !self.eof => {
                if self.outcome.is_none() {
                    self.input.extend(bytes);
                }
            }
            Input::Resize { size } if self.options.tty => {
                size.validate()?;
                self.resize = Some(size);
            }
            Input::Eof if !self.options.tty => self.eof = true,
            Input::Signal { signal } => self.signal(to_signal(signal)?),
            _ => return Err(Error::invalid("invalid input for this command")),
        }
        Ok(())
    }

    fn signal(&mut self, signal: Signal) {
        if self.outcome.is_none() {
            self.signals.push_back(signal);
        }
    }

    fn capture_available(&mut self) -> bool {
        while self.retained > BUFFER_BYTES - CHUNK || self.output.len() >= MAX_OUTPUT_CHUNKS {
            let Some(first) = self.output.front() else {
                break;
            };
            let preserving_initial = self
                .initial_attachment_deadline
                .is_some_and(|deadline| Instant::now() < deadline);
            if (self.attached || preserving_initial)
                && first.offset + len_u64(first.bytes.len()) > self.sent
            {
                return false;
            }
            if let Some(first) = self.output.pop_front() {
                self.retained -= first.bytes.len();
            }
        }
        true
    }

    fn append(&mut self, bytes: &[u8], stream: Stream) -> Result<()> {
        let offset = self.next;
        self.next = self
            .next
            .checked_add(len_u64(bytes.len()))
            .ok_or_else(|| Error::conflict("session output offset exhausted"))?;
        self.retained += bytes.len();
        // A program that writes line by line would otherwise use up the chunks.
        if let Some(last) = self.output.back_mut()
            && last.stream == stream
            && last.bytes.len() + bytes.len() <= CHUNK
        {
            last.bytes.extend_from_slice(bytes);
            return Ok(());
        }

        self.output.push_back(Chunk {
            offset,
            stream,
            bytes: bytes.to_vec(),
        });
        // Bound metadata too, even for alternating one-byte stdout/stderr reads.
        while self.retained > BUFFER_BYTES || self.output.len() > MAX_OUTPUT_CHUNKS {
            if let Some(old) = self.output.pop_front() {
                self.retained -= old.bytes.len();
            }
        }
        Ok(())
    }

    fn event(&self, offset: u64) -> Result<Option<Event>> {
        let first = self.output.front().map_or(self.next, |chunk| chunk.offset);
        if offset < first {
            return Ok(Some(Event::Gap { offset: first }));
        }

        for chunk in &self.output {
            if offset < chunk.offset + len_u64(chunk.bytes.len()) {
                let start = to_usize(offset - chunk.offset, "session output offset")?;
                return Ok(Some(Event::Data {
                    offset,
                    stderr: chunk.stream == Stream::Stderr,
                    bytes: chunk.bytes[start..].to_vec(),
                }));
            }
        }

        if let Some(message) = &self.failure {
            return Ok(Some(Event::Error {
                message: message.clone(),
            }));
        }
        Ok(self
            .outcome
            .filter(|_| self.drained)
            .map(|outcome| Event::Exit {
                outcome,
                timed_out: self.timed_out,
            }))
    }

    fn read(&mut self, offset: u64) -> Result<Output> {
        if offset > self.next {
            return Err(Error::invalid(format!(
                "the command has written {} bytes, not {offset}",
                self.next
            )));
        }

        // Whoever reads isn't about to attach, so the command writes on.
        self.initial_attachment_deadline = None;
        let first = self.output.front().map_or(self.next, |chunk| chunk.offset);
        let offset = offset.max(first);
        let mut output = Output {
            offset,
            next: offset,
            timed_out: self.timed_out,
            ..Output::default()
        };
        for chunk in &self.output {
            let start = output.next.saturating_sub(chunk.offset);
            if start >= len_u64(chunk.bytes.len()) {
                continue;
            }

            let unread = &chunk.bytes[to_usize(start, "command output offset")?..];
            let bytes = &unread[..unread.len().min(MAX_READ - output.len())];
            output.next += len_u64(bytes.len());
            match chunk.stream {
                Stream::Stdout => output.stdout.extend_from_slice(bytes),
                Stream::Stderr => output.stderr.extend_from_slice(bytes),
            }
        }

        if output.next == self.next {
            if let Some(message) = self.failure.as_ref().filter(|_| output.is_empty()) {
                return Err(Error::internal(message.clone()));
            }

            output.exit = self
                .outcome
                .filter(|_| self.drained && self.failure.is_none());
        }
        Ok(output)
    }
}

pub(crate) struct Session {
    pub(crate) pid: Pid,

    state: Arc<Mutex<State>>,

    input: Option<File>,

    output: Vec<(File, Stream)>,
}

impl Session {
    fn shared(&self) -> SharedState {
        Arc::clone(&self.state)
    }

    pub(crate) fn active(&self) -> bool {
        let state = lock(&self.state);
        state.outcome.is_none() || !state.drained
    }

    pub(crate) fn exited(&self, outcome: ExitOutcome) -> bool {
        let mut state = lock(&self.state);
        if state.outcome.is_some() {
            return false;
        }

        state.outcome = Some(outcome);
        true
    }

    pub(crate) fn read(&self, offset: u64) -> Result<Output> {
        lock(&self.state).read(offset)
    }

    pub(crate) fn signal(&self, signal: Signal) {
        lock(&self.state).signal(signal);
    }

    pub(crate) fn tick(&mut self) {
        let mut state = lock(&self.state);
        if state.outcome.is_none() {
            deliver_controls(&mut state, self.input.as_ref(), self.pid);
            enforce_limit(&mut state, self.input.as_ref(), self.pid);
            write_input(&mut state, &mut self.input);
        } else {
            state.input.clear();
        }

        if state.eof && state.input.is_empty() && !state.options.tty {
            self.input.take();
        }

        let failed = read_output(&mut state, &mut self.output);
        // What a command left behind may keep its output open, and nobody waits
        // for that after the time limit.
        if state.timed_out && state.outcome.is_some() {
            self.output.clear();
        }

        state.drained = self.output.is_empty();
        if state.drained && state.outcome.is_some() {
            self.input.take();
        }

        if let Some(error) = failed {
            state.failure = Some(format!("command I/O failed: {}", reason::of(&error)));
        }
    }
}

fn deliver_controls(state: &mut State, master: Option<&File>, leader: Pid) {
    if let Some(size) = state.resize.take()
        && let Some(master) = master
        && let Err(error) = termios::tcsetwinsize(master, winsize(size))
    {
        state.failure = Some(format!("terminal resize failed: {}", reason::of(&error)));
    }

    if state.signals.is_empty() {
        return;
    }

    let group = if state.options.tty {
        foreground(master)
    } else {
        Some(leader)
    };
    for signal in state.signals.drain(..) {
        // Only an unreaped leader's group can be signalled, avoiding PID reuse.
        if let Some(group) = group {
            let _ = kill_process_group(group, signal);
        }
    }
}

fn foreground(master: Option<&File>) -> Option<Pid> {
    termios::tcgetpgrp(master?).ok()
}

// Ends a command whose time is up, first with SIGTERM and then with SIGKILL.
fn enforce_limit(state: &mut State, master: Option<&File>, leader: Pid) {
    let now = Instant::now();
    if state.limit.is_none_or(|limit| now < limit) {
        return;
    }

    let signal = if state.timed_out {
        state.limit = None;
        Signal::KILL
    } else {
        state.timed_out = true;
        state.limit = Some(now + TERM_GRACE);
        Signal::TERM
    };
    let _ = kill_process_group(leader, signal);
    // A shell on a terminal gives each job a group of its own.
    if state.options.tty
        && let Some(group) = foreground(master).filter(|group| *group != leader)
    {
        let _ = kill_process_group(group, signal);
    }
}

fn write_input(state: &mut State, input: &mut Option<File>) {
    let Some(writer) = input else {
        return;
    };
    let bytes = state.input.make_contiguous();
    if bytes.is_empty() {
        return;
    }

    match writer.write(&bytes[..bytes.len().min(CHUNK)]) {
        Ok(count) => {
            state.input.drain(..count);
        }
        Err(error) if not_ready(&error) => {}
        // The command closed its input or its terminal hung up.
        Err(error) if matches!(Errno::from_io_error(&error), Some(Errno::IO | Errno::PIPE)) => {
            state.input.clear();
            state.eof = true;
        }
        Err(error) => {
            state.failure = Some(format!("command input failed: {}", reason::of(&error)));
            state.input.clear();
            state.eof = true;
            input.take();
        }
    }
}

fn read_output(state: &mut State, outputs: &mut Vec<(File, Stream)>) -> Option<Error> {
    let mut bytes = [0; CHUNK];
    let mut failed = None;
    outputs.retain_mut(|(output, stream)| {
        // Bounded work per command keeps management and other sessions responsive.
        for _ in 0..MAX_READS_PER_TICK {
            if !state.capture_available() {
                break;
            }
            match output.read(&mut bytes) {
                Ok(0) => return false,
                Ok(count) => {
                    if let Err(error) = state.append(&bytes[..count], *stream) {
                        failed = Some(error);
                        return false;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error)
                    if state.options.tty && Errno::from_io_error(&error) == Some(Errno::IO) =>
                {
                    return false;
                }
                Err(error) => {
                    failed = Some(error.into());
                    return false;
                }
            }
        }
        true
    });
    failed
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
) -> Result<Session> {
    options.validate()?;
    if let Some(size) = initial_size {
        size.validate()?;
    }

    let mut command = command(argv);
    if options.tty {
        command.env("TERM", "xterm-256color");
    }

    command.envs(&context.env);
    let (input, output) = if options.tty {
        terminal_streams(&mut command, context, initial_size)?
    } else {
        pipe_streams(&mut command, options)?
    };
    // Finish all fallible descriptor setup before the executable can run.
    for file in input.iter().chain(output.iter().map(|(file, _)| file)) {
        nonblocking(file)?;
    }

    let confinement = Confinement::create(context)?;
    let stdin = io::stdin();
    // SAFETY: all memory and handles are prepared before fork. No allocation,
    // locking, or guest-controlled path resolution happens in the parent root.
    unsafe {
        command.pre_exec(move || {
            process::setsid()?;
            if options.tty {
                process::ioctl_tiocsctty(&stdin)?;
            }

            confinement.enter()
        });
    }

    let child = command.spawn()?;
    let pid = Pid::from_child(&child);
    // PID 1 records the leader before its next reap, independently of attachments.
    drop(child);
    Ok(Session {
        pid,
        input,
        output,
        state: Arc::new(Mutex::new(State::new(options))),
    })
}

type Streams = (Option<File>, Vec<(File, Stream)>);

fn terminal_streams(
    command: &mut Command,
    context: &LaunchContext,
    initial_size: Option<Size>,
) -> Result<Streams> {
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
            Err(Errno::NOTTY) => fs::open(
                pty::ptsname(&master, Vec::new())?.as_c_str(),
                OFlags::RDWR | OFlags::NOCTTY | OFlags::CLOEXEC,
                Mode::empty(),
            )?,
            Err(error) => return Err(error.into()),
        },
    );
    // Grant the image user access to its terminal without exposing other PTYs.
    fs::fchown(
        &slave,
        Some(context.identity.uid),
        Some(context.identity.gid),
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
    Ok((Some(master.try_clone()?), vec![(master, Stream::Stdout)]))
}

fn pipe_streams(command: &mut Command, options: Options) -> Result<Streams> {
    let input = if options.stdin {
        let (read, write) = pipe::pipe_with(PipeFlags::CLOEXEC)?;
        command.stdin(Stdio::from(read));
        Some(File::from(write))
    } else {
        command.stdin(Stdio::null());
        None
    };
    let (stdout_read, stdout_write) = pipe::pipe_with(PipeFlags::CLOEXEC)?;
    let (stderr_read, stderr_write) = pipe::pipe_with(PipeFlags::CLOEXEC)?;
    command
        .stdout(Stdio::from(stdout_write))
        .stderr(Stdio::from(stderr_write));
    Ok((
        input,
        vec![
            (File::from(stdout_read), Stream::Stdout),
            (File::from(stderr_read), Stream::Stderr),
        ],
    ))
}

struct Attachment(Arc<Mutex<State>>);

impl Drop for Attachment {
    fn drop(&mut self) {
        lock(&self.0).attached = false;
    }
}

fn attach(
    mut wire: Handshake,
    request: Attach,
    registry: &Registry,
    attempt: AttemptId,
    stop: &StopFlag,
) -> Result<()> {
    let state = match claim(registry, &request, attempt) {
        Ok(state) => state,
        Err(reason) => return Ok(write_frame(&mut wire, &Event::Rejected { reason })?),
    };

    let _attachment = Attachment(Arc::clone(&state));
    write_frame(&mut wire, &Event::Attached)?;
    let mut socket = wire.into_socket();
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    socket.set_nonblocking(true)?;
    let mut decoder = FrameDecoder::default();
    let mut offset = request.offset;
    let mut pending: Option<Pending> = None;
    let mut terminal_sent = false;
    while !stop.is_stopped() {
        let mut progress = false;
        if hung_up(&socket)? {
            return Ok(());
        }

        // Leave bytes in the transport when the command cannot accept more input.
        let can_read = {
            let state = lock(&state);
            state.input.len() <= BUFFER_BYTES - CHUNK && state.signals.len() < MAX_QUEUED_SIGNALS
        };
        if can_read && let Some(input) = decoder.read::<Input>(&mut socket)? {
            progress = true;
            lock(&state).apply(input)?;
        }

        let event = if pending.is_none() && !terminal_sent {
            lock(&state).event(offset)?
        } else {
            None
        };
        if let Some(event) = event {
            pending = Some(Pending::create(&event, offset)?);
        }

        if let Some(frame) = &mut pending {
            match socket.write(&frame.bytes[frame.written..]) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(count) => {
                    progress = true;
                    frame.written += count;
                    if frame.written == frame.bytes.len() {
                        offset = frame.next;
                        terminal_sent = frame.terminal;
                        lock(&state).sent = offset;
                        pending = None;
                    }
                }
                Err(error) if not_ready(&error) => {}
                Err(error) => return Err(error.into()),
            }
        }
        if !progress {
            thread::sleep(ATTACHMENT_INTERVAL);
        }
    }
    Ok(())
}

fn claim(
    registry: &Registry,
    request: &Attach,
    attempt: AttemptId,
) -> Result<SharedState, Rejection> {
    let state = if request.version == capsid_protocol::VERSION && request.attempt_id == attempt {
        registry.get(&request.exec_id)
    } else {
        None
    };
    let Some(state) = state else {
        return Err(Rejection::Unknown);
    };
    {
        let mut claimed = lock(&state);
        if claimed.attached {
            return Err(Rejection::Busy);
        }

        if request.offset > claimed.next {
            return Err(Rejection::OffsetAhead);
        }

        claimed.attached = true;
        claimed.initial_attachment_deadline = None;
        claimed.sent = request.offset;
    }
    Ok(state)
}

fn hung_up(socket: &impl AsFd) -> Result<bool> {
    let mut descriptor = [event::PollFd::new(socket, PollFlags::RDHUP)];
    event::poll(
        &mut descriptor,
        Some(&Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        }),
    )?;
    Ok(descriptor[0]
        .revents()
        .intersects(PollFlags::RDHUP | PollFlags::HUP))
}

impl Pending {
    fn create(event: &Event, offset: u64) -> Result<Self> {
        let next = match event {
            Event::Data { offset, bytes, .. } => *offset + len_u64(bytes.len()),
            Event::Gap { offset } => *offset,
            _ => offset,
        };
        let mut bytes = Vec::new();
        write_frame(&mut bytes, event)?;
        Ok(Self {
            bytes,
            written: 0,
            next,
            terminal: matches!(event, Event::Exit { .. } | Event::Error { .. }),
        })
    }
}

pub(crate) struct Service(Server);

impl Service {
    pub(crate) fn start(
        transport: &Transport,
        registry: Registry,
        attempt: AttemptId,
    ) -> Result<Self> {
        let listener = transport.listen(ports::SESSION)?;
        Ok(Self(Server::start(
            listener,
            "exec-attachments",
            move |mut wire, stop| {
                let request: Attach = read_frame(&mut wire)?;
                attach(wire, request, &registry, attempt, &stop)
            },
        )?))
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        self.0.check()
    }
}
