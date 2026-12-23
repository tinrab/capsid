use std::{
    collections::BTreeSet,
    fs::File,
    future,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::{FileTypeExt, MetadataExt},
    },
};

use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_protocol::{
    ExitOutcome,
    session::{CHUNK, Event, Input, Size},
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

use crate::output::{self, Output};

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

    signal: Option<i32>,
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

    // Sent to the command once this process is attached to it.
    pub(crate) fn signal(mut self, signal: Option<i32>) -> Self {
        self.signal = signal;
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
            signal: None,
        })
    }

    pub(crate) async fn run(
        mut self,
        stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        offset: u64,
    ) -> Result<ExitOutcome> {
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
            sink: self.sink,
            offset,
            pending: None,
            next_size: None,
            signals: self.signal.into_iter().collect(),
            writable: true,
        };
        let mut buffer = [0; CHUNK];
        loop {
            exchange.queue_control();
            let writable = exchange.writable;
            let pending = exchange.pending.is_some();
            tokio::select! {
                event = incoming.recv() => {
                    if let Some(outcome) = exchange.output(event)? {
                        return Ok(outcome);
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
                _ = interrupt.recv() => exchange.signal(2),
                _ = terminate.recv() => exchange.signal(15),
                _ = quit.recv() => exchange.signal(3),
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

struct Exchange {
    sink: Sink,

    offset: u64,

    pending: Option<Input>,

    next_size: Option<Size>,

    signals: BTreeSet<i32>,

    writable: bool,
}

impl Exchange {
    fn queue_control(&mut self) {
        if self.pending.is_none() {
            self.pending = self
                .signals
                .pop_first()
                .map(|signal| Input::Signal { signal })
                .or_else(|| self.next_size.take().map(|size| Input::Resize { size }));
        }
    }

    fn signal(&mut self, signal: i32) {
        if self.writable {
            self.signals.insert(signal);
        }
    }

    fn output(&mut self, event: Option<Result<Event>>) -> Result<Option<ExitOutcome>> {
        let offset = self.offset;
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
                self.offset = offset
                    .checked_add(len_u64(bytes.len()))
                    .ok_or_else(|| Error::internal("output offset overflow"))?;
                match self.sink {
                    Sink::Events => write_event(
                        &mut output::stdout(),
                        &OutputEvent::data(stderr, start, bytes),
                    )?,
                    Sink::Streams if !stderr => {
                        let mut stdout = output::stdout();
                        stdout.write_all(&bytes)?;
                        stdout.flush()?;
                    }
                    Sink::Streams | Sink::Stderr => {
                        let mut stderr = io::stderr();
                        stderr.write_all(&bytes)?;
                        stderr.flush()?;
                    }
                }
                Ok(None)
            }
            Event::Gap { offset: first } if first >= offset => {
                if self.sink == Sink::Events {
                    write_event(
                        &mut output::stdout(),
                        &OutputEvent::Gap {
                            from: offset,
                            to: first,
                        },
                    )?;
                } else {
                    eprintln!("exec output bytes {offset}..{first} exceeded retained history");
                }

                self.offset = first;
                Ok(None)
            }
            Event::Exit { outcome } => {
                if self.sink == Sink::Events {
                    write_event(&mut output::stdout(), &OutputEvent::Exit { outcome })?;
                }
                Ok(Some(outcome))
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
