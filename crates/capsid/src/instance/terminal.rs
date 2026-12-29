use std::{
    collections::VecDeque,
    fs::File,
    future,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::{FileTypeExt, MetadataExt},
    },
    process::ExitCode,
};

use capsid_core::{is_default, len_u64};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_protocol::{
    ExitOutcome, Signal,
    session::{self, CHUNK, Event, Input, Size},
};
use rustix::{
    fs::{self, Mode, OFlags},
    termios::{self, OptionalActions, Termios},
};
use serde::Serialize;
use tokio::{
    io::{AsyncRead, AsyncWrite, split, unix::AsyncFd},
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    task::JoinHandle,
};

use crate::{
    exit,
    output::{self, Output},
};

enum Source {
    Regular(File),
    Pollable(AsyncFd<File>),
}

impl Source {
    async fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        match self {
            Self::Regular(input) => input.read(bytes),
            Self::Pollable(input) => loop {
                let mut ready = input.readable().await?;
                if let Ok(result) = ready.try_io(|input| input.get_ref().read(bytes)) {
                    return result;
                }
            },
        }
    }
}

struct Console {
    file: File,

    original: Termios,

    raw: bool,
}

impl Console {
    fn size(&self) -> Result<Size> {
        let dimensions = termios::tcgetwinsize(&self.file)?;
        let size = Size {
            rows: dimensions.ws_row,
            columns: dimensions.ws_col,
        };
        size.validate()?;
        Ok(size)
    }

    fn raw(&mut self) -> io::Result<()> {
        let mut settings = self.original.clone();
        settings.make_raw();
        termios::tcsetattr(&self.file, OptionalActions::Now, &settings)?;
        self.raw = true;
        Ok(())
    }
}

impl Drop for Console {
    fn drop(&mut self) {
        if self.raw {
            let _ = termios::tcsetattr(&self.file, OptionalActions::Now, &self.original);
        }
    }
}

struct ReaderTask(JoinHandle<()>);

impl Drop for ReaderTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) struct Terminal {
    input: Option<Source>,

    console: Option<Console>,

    sink: Sink,
}

// Where a command's output goes: to this process's stdout and stderr, as
// `--json` events on stdout, or all to stderr, which leaves stdout to what the
// CLI prints itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sink {
    Streams,
    Events,
    Stderr,
}

impl Sink {
    pub(crate) fn of(output: Output) -> Self {
        if output.json {
            Self::Events
        } else {
            Self::Streams
        }
    }
}

// One line of `capsid exec --json`: output keeps its stream, so a caller can
// tell stdout from stderr and the command's exit from a CLI error.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum OutputEvent {
    Stdout {
        offset: u64,
        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },
    Stderr {
        offset: u64,
        #[serde(with = "capsid_core::encoding")]
        data: Vec<u8>,
    },
    Gap {
        from: u64,
        to: u64,
    },
    Exit {
        outcome: ExitOutcome,
        #[serde(skip_serializing_if = "is_default")]
        timed_out: bool,
    },
}

impl OutputEvent {
    pub(crate) fn data(stderr: bool, offset: u64, data: Vec<u8>) -> Self {
        if stderr {
            Self::Stderr { offset, data }
        } else {
            Self::Stdout { offset, data }
        }
    }
}

pub(crate) fn write_event(out: &mut impl Write, event: &OutputEvent) -> Result<()> {
    serde_json::to_writer(&mut *out, event)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}

impl Terminal {
    pub(crate) fn sink(mut self, sink: Sink) -> Self {
        self.sink = sink;
        self
    }

    pub(crate) fn size(&self) -> Result<Option<Size>> {
        self.console.as_ref().map(Console::size).transpose()
    }

    #[expect(
        unsafe_code,
        reason = "AsyncFd owns a stable descriptor until deregistration, with no raw descriptor replacement"
    )]
    pub(crate) fn prepare(interactive: bool, tty: bool) -> Result<Self> {
        let stdin = io::stdin();
        let console = if tty {
            if !termios::isatty(&stdin) || !termios::isatty(io::stdout()) {
                return Err(Error::invalid(
                    "-t requires a terminal on stdin and stdout; use -i for pipes",
                ));
            }

            let file = File::from(stdin.as_fd().try_clone_to_owned()?);
            let console = Console {
                original: termios::tcgetattr(&file)?,
                file,
                raw: false,
            };
            console.size()?;
            Some(console)
        } else {
            None
        };
        let input = if interactive {
            let file = File::from(stdin.as_fd().try_clone_to_owned()?);
            let metadata = file.metadata()?;
            let null =
                metadata.file_type().is_char_device() && metadata.rdev() == fs::makedev(1, 3);
            if metadata.is_file() || null {
                Some(Source::Regular(file))
            } else {
                // dup() shares status flags with the caller and often stdout.
                // Reopening our owned fd gives polling its own NONBLOCK flag.
                let isolated = File::from(
                    fs::open(
                        format!("/proc/self/fd/{}", file.as_raw_fd()),
                        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY,
                        Mode::empty(),
                    )
                    .map_err(|error| {
                        let error = Error::from(error);
                        Error::failure(
                            error.category(),
                            "cannot open an independent stdin descriptor for streaming exec",
                        )
                        .with_source(error)
                    })?,
                );
                let reopened = isolated.metadata()?;
                if (
                    metadata.dev(),
                    metadata.ino(),
                    metadata.rdev(),
                    metadata.file_type(),
                ) != (
                    reopened.dev(),
                    reopened.ino(),
                    reopened.rdev(),
                    reopened.file_type(),
                ) {
                    return Err(Error::conflict(
                        "streaming stdin identity changed while opening it",
                    ));
                }

                // SAFETY: File owns its fd until AsyncFd deregisters it.
                let pollable = unsafe { AsyncFd::register(isolated) }.map_err(|error| {
                    Error::internal("cannot poll stdin for streaming exec").with_source(error)
                })?;
                Some(Source::Pollable(pollable))
            }
        } else {
            None
        };
        Ok(Self {
            input,
            console,
            sink: Sink::Streams,
        })
    }

    pub(crate) async fn run(
        mut self,
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        offset: u64,
    ) -> Result<Ended> {
        let mut resize = signal(SignalKind::window_change())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let mut quit = signal(SignalKind::quit())?;
        let mut hangup = signal(SignalKind::hangup())?;
        let (mut reader, mut writer) = split(stream);
        if let Some(console) = &mut self.console {
            net::write_frame(
                &mut writer,
                &Input::Resize {
                    size: console.size()?,
                },
            )
            .await?;
            if self.input.is_some() {
                console.raw()?;
            }
        }

        let (events, mut incoming) = mpsc::channel(2);
        let _reader = ReaderTask(tokio::spawn(async move {
            loop {
                let event = net::read_frame::<Event>(&mut reader)
                    .await
                    .map_err(Error::from);
                let last = !matches!(&event, Ok(Event::Data { .. } | Event::Gap { .. }));
                if events.send(event).await.is_err() || last {
                    break;
                }
            }
        }));
        let (outgoing, mut inputs) = mpsc::channel::<Input>(1);
        let (write_errors, mut failures) = mpsc::channel(1);
        let _writer = ReaderTask(tokio::spawn(async move {
            while let Some(input) = inputs.recv().await {
                if let Err(error) = net::write_frame(&mut writer, &input).await {
                    let _ = write_errors.send(error).await;
                    return;
                }
            }
        }));
        let mut exchange = Exchange {
            printer: Printer::new(self.sink, offset),
            pending: None,
            next_size: None,
            signals: VecDeque::new(),
            writable: true,
        };
        let mut buffer = [0; CHUNK];
        loop {
            exchange.queue_control();
            let writable = exchange.writable;
            let pending = exchange.pending.is_some();
            tokio::select! {
                event = incoming.recv() => {
                    if let Some(ended) = exchange.output(event)? {
                        return Ok(ended);
                    }
                }
                // Output may still contain a confirmed exit after its input
                // closes. Keep draining instead of discarding that result.
                _ = failures.recv(), if writable => self.stop_writing(&mut exchange),
                permit = outgoing.reserve(), if writable && pending => match permit {
                    Ok(permit) => {
                        if let Some(input) = exchange.pending.take() {
                            permit.send(input);
                        }
                    }
                    Err(_) => self.stop_writing(&mut exchange),
                },
                count = read_input(&mut self.input, &mut buffer), if writable && !pending => {
                    self.read(&mut exchange, &buffer[..count?])?;
                }
                _ = resize.recv(), if writable && self.console.is_some() => {
                    exchange.next_size = self.console.as_ref().map(Console::size).transpose()?;
                }
                _ = interrupt.recv() => exchange.signal(Signal::INT),
                _ = terminate.recv() => exchange.signal(Signal::TERM),
                _ = quit.recv() => exchange.signal(Signal::QUIT),
                _ = hangup.recv() => return Err(Error::conflict(HUNG_UP)),
            }
        }
    }

    fn stop_writing(&mut self, exchange: &mut Exchange) {
        self.input = None;
        exchange.writable = false;
        exchange.pending = None;
        exchange.signals.clear();
        exchange.next_size = None;
    }

    fn read(&mut self, exchange: &mut Exchange, bytes: &[u8]) -> Result<()> {
        if !bytes.is_empty() {
            exchange.pending = Some(Input::Data {
                bytes: bytes.to_vec(),
            });
            return Ok(());
        }

        self.input = None;
        if self.console.is_some() {
            return Err(Error::conflict(
                "local terminal closed; guest command remains running",
            ));
        }

        exchange.pending = Some(Input::Eof);
        Ok(())
    }
}

const HUNG_UP: &str = "local terminal hung up; guest command remains running";

// How a command ended, and whether the guest ended it at its time limit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ended {
    pub(crate) outcome: ExitOutcome,

    pub(crate) timed_out: bool,
}

impl Ended {
    pub(crate) fn succeeded(self) -> bool {
        !self.timed_out && self.outcome == ExitOutcome::Code(0)
    }

    pub(crate) fn code(self) -> Result<ExitCode> {
        if self.timed_out {
            return Err(Error::timed_out(
                "the command ran longer than its time limit and was ended",
            ));
        }
        Ok(exit::outcome(self.outcome))
    }
}

// Writes a command's output to its sink, from an offset on.
pub(crate) struct Printer {
    sink: Sink,

    pub(crate) offset: u64,
}

impl Printer {
    pub(crate) fn new(sink: Sink, offset: u64) -> Self {
        Self { sink, offset }
    }

    fn data(&mut self, stderr: bool, bytes: Vec<u8>) -> Result<()> {
        let start = self.offset;
        self.offset = start
            .checked_add(len_u64(bytes.len()))
            .ok_or_else(|| Error::internal("output offset overflow"))?;
        match self.sink {
            Sink::Events => write_event(
                &mut output::stdout(),
                &OutputEvent::data(stderr, start, bytes),
            ),
            Sink::Streams if !stderr => write_bytes(&mut output::stdout(), &bytes),
            Sink::Streams | Sink::Stderr => write_bytes(&mut io::stderr(), &bytes),
        }
    }

    fn gap(&mut self, to: u64) -> Result<()> {
        let from = self.offset;
        self.offset = to;
        if self.sink == Sink::Events {
            return write_event(&mut output::stdout(), &OutputEvent::Gap { from, to });
        }

        eprintln!("exec output bytes {from}..{to} exceeded retained history");
        Ok(())
    }

    fn exit(&self, ended: Ended) -> Result<()> {
        if self.sink == Sink::Events {
            let Ended { outcome, timed_out } = ended;
            write_event(
                &mut output::stdout(),
                &OutputEvent::Exit { outcome, timed_out },
            )?;
        }
        Ok(())
    }

    // Writes one read of a command's output, which has each stream in one
    // piece, and returns how the command ended once all of it was read.
    pub(crate) fn page(&mut self, page: session::Output) -> Result<Option<Ended>> {
        page.validate()?;
        if page.offset > self.offset {
            self.gap(page.offset)?;
        }

        for (stderr, bytes) in [(false, page.stdout), (true, page.stderr)] {
            if !bytes.is_empty() {
                self.data(stderr, bytes)?;
            }
        }

        let ended = page.exit.map(|outcome| Ended {
            outcome,
            timed_out: page.timed_out,
        });
        if let Some(ended) = ended {
            self.exit(ended)?;
        }
        Ok(ended)
    }
}

fn write_bytes(out: &mut impl Write, bytes: &[u8]) -> Result<()> {
    out.write_all(bytes)?;
    out.flush()?;
    Ok(())
}

struct Exchange {
    printer: Printer,

    pending: Option<Input>,

    next_size: Option<Size>,

    signals: VecDeque<Signal>,

    writable: bool,
}

impl Exchange {
    fn queue_control(&mut self) {
        if self.pending.is_none() {
            self.pending = self
                .signals
                .pop_front()
                .map(|signal| Input::Signal { signal })
                .or_else(|| self.next_size.take().map(|size| Input::Resize { size }));
        }
    }

    fn signal(&mut self, signal: Signal) {
        if self.writable {
            self.signals.push_back(signal);
        }
    }

    fn output(&mut self, event: Option<Result<Event>>) -> Result<Option<Ended>> {
        let offset = self.printer.offset;
        let event = event
            .ok_or_else(|| Error::internal("output reader stopped"))?
            .map_err(|error| {
                Error::failure(error.category(), format!(
                    "exec connection lost at output offset {offset}; retry the original request ID to reattach, command was not rerun"
                )).with_source(error)
            })?;
        match event {
            Event::Data {
                offset: start,
                stderr,
                bytes,
            } if start == offset && bytes.len() <= CHUNK => {
                self.printer.data(stderr, bytes)?;
                Ok(None)
            }
            Event::Gap { offset: first } if first >= offset => {
                self.printer.gap(first)?;
                Ok(None)
            }
            Event::Exit { outcome, timed_out } => {
                let ended = Ended { outcome, timed_out };
                self.printer.exit(ended)?;
                Ok(Some(ended))
            }
            Event::Error { message } => Err(Error::internal(message)),
            _ => Err(Error::internal("invalid streaming output or byte offset")),
        }
    }
}

async fn read_input(input: &mut Option<Source>, bytes: &mut [u8]) -> io::Result<usize> {
    match input {
        Some(input) => input.read(bytes).await,
        None => future::pending().await,
    }
}
