use std::time::Duration;

use capsid_client::{Client, Query};
use capsid_core::{Category, is_default, len_u64, millis};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    Instance, InstanceId, RequestId,
    api::{ExecRequest, SignalRequest, route},
};
use capsid_protocol::{
    ExecOverrides, ExitOutcome, GuestResult, Signal,
    session::{self, BUFFER_BYTES, CHUNK, Event, Input},
};
use serde::Serialize;
use tokio::{
    io::split,
    time::{self, Instant},
};

use crate::{
    cli::parse,
    instance::{exec, files::Files},
};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(600);

const READ_INTERVAL: Duration = Duration::from_millis(100);

// The daemon holds a read this long while the command writes nothing.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

// A command without a terminal.
#[derive(Default)]
pub(crate) struct Command {
    pub(crate) argv: Vec<String>,

    pub(crate) workdir: Option<String>,

    pub(crate) user: Option<String>,

    pub(crate) env: Vec<String>,

    pub(crate) timeout: Option<Duration>,
}

// What a command wrote, and how it ended once it did.
#[derive(Debug, Serialize)]
pub(crate) struct Reading {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) exit: Option<ExitOutcome>,

    #[serde(skip_serializing_if = "is_default")]
    pub(crate) timed_out: bool,

    pub(crate) stdout: String,

    pub(crate) stderr: String,

    // Bytes that aren't in either stream, since there were too many.
    #[serde(skip_serializing_if = "is_default")]
    pub(crate) lost: u64,

    // Where the next reading goes on.
    #[serde(skip)]
    pub(crate) next: u64,
}

impl Reading {
    // What the program printed that takes code for `what` in a sandbox.
    pub(crate) fn printed(&self, what: &str) -> Result<&str> {
        match self.exit {
            Some(ExitOutcome::Code(0)) => Ok(&self.stdout),
            None => Err(Error::timed_out(format!("{what} did not answer"))),
            _ if self.timed_out => Err(Error::timed_out(format!("{what} did not answer"))),
            Some(ExitOutcome::Signal(_)) => Err(Error::conflict("a signal ended the command")),
            Some(_) => Err(Error::invalid(format!(
                "{what} in this sandbox takes no code from Capsid: {}",
                self.stderr.trim()
            ))),
        }
    }
}

// The end of each output stream, up to `keep` bytes.
struct Tail {
    keep: usize,

    stdout: Vec<u8>,

    stderr: Vec<u8>,

    lost: u64,

    next: u64,
}

impl Tail {
    fn new(keep: usize, offset: u64) -> Self {
        Self {
            keep,
            stdout: Vec::new(),
            stderr: Vec::new(),
            lost: 0,
            next: offset,
        }
    }

    // Goes on at `offset`, past what the sandbox stopped keeping.
    fn skip_to(&mut self, offset: u64) {
        self.lost += offset.saturating_sub(self.next);
        self.next = self.next.max(offset);
    }

    fn push(&mut self, stderr: bool, bytes: &[u8]) {
        let kept = if stderr {
            &mut self.stderr
        } else {
            &mut self.stdout
        };
        kept.extend_from_slice(bytes);
        let over = kept.len().saturating_sub(self.keep);
        kept.drain(..over);
        self.lost += len_u64(over);
        self.next += len_u64(bytes.len());
    }

    fn reading(&self, exit: Option<ExitOutcome>, timed_out: bool) -> Reading {
        let text = |bytes| String::from_utf8_lossy(bytes).into_owned();
        Reading {
            exit,
            timed_out,
            stdout: text(&self.stdout),
            stderr: text(&self.stderr),
            lost: self.lost,
            next: self.next,
        }
    }
}

// Starts the command in the sandbox's current attempt, or finds the one that
// the same request started.
pub(crate) async fn start(
    client: &Client,
    instance: &Instance,
    request: RequestId,
    command: Command,
) -> Result<()> {
    exec::start(
        client,
        instance.id,
        &accept(instance, request, command, false)?,
    )
    .await
}

// Starts a command that reads `content` from `file`, and then removes it.
pub(crate) async fn start_with_file(
    client: &Client,
    instance: &Instance,
    request: RequestId,
    command: Command,
    file: &str,
    content: String,
) -> Result<()> {
    // A repeated request leaves the file of the first one alone.
    if exists(client, instance.id, request).await? {
        return Ok(());
    }

    Files::of(client, instance)?
        .write_at(file, 0, content.into_bytes(), true)
        .await?;
    start(client, instance, request, command).await
}

fn accept(
    instance: &Instance,
    request_id: RequestId,
    command: Command,
    stdin: bool,
) -> Result<ExecRequest> {
    let mut overrides = ExecOverrides {
        user: command.user,
        working_directory: command.workdir,
        environment: Default::default(),
    };
    overrides.validate()?;
    overrides.environment = parse::variables("env", command.env)?;
    let options = session::Options {
        stdin,
        tty: false,
        timeout_ms: command.timeout.map(millis),
    };
    options.validate()?;
    Ok(ExecRequest {
        expected_attempt: Some(instance.attempt),
        request_id,
        argv: command.argv,
        overrides,
        bundles: Vec::new(),
        options,
        initial_size: None,
    })
}

// Whether a request started a command in the sandbox's current attempt.
async fn exists(client: &Client, instance: InstanceId, request: RequestId) -> Result<bool> {
    match read(client, instance, request, 0, 0, Instant::now()).await {
        Err(error) if error.category() == Category::NotFound => Ok(false),
        found => found.map(|_| true),
    }
}

// Reads what a started command writes from `offset` on until it exits or the
// deadline comes. Any number of clients can.
pub(crate) async fn read(
    client: &Client,
    instance: InstanceId,
    request: RequestId,
    offset: u64,
    keep: usize,
    deadline: Instant,
) -> Result<Reading> {
    let path = route::instance_exec_output(instance, request);
    let mut tail = Tail::new(keep, offset);
    let mut late = 0;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let query = Query::new(path.as_str())
            .with("offset", tail.next)
            .with("wait_ms", millis(left.min(READ_TIMEOUT)));
        let GuestResult::Exec { output } = client.get(&query.into_path()).await? else {
            return Err(Error::unexpected_reply("the sandbox's agent"));
        };
        tail.skip_to(output.offset);
        tail.push(false, &output.stdout);
        tail.push(true, &output.stderr);
        if output.exit.is_some() {
            return Ok(tail.reading(output.exit, output.timed_out));
        }

        // One read may not bring all that the sandbox keeps, and a command may
        // write faster than this reads.
        if left.is_zero() {
            late += output.len();
            if output.is_empty() || late >= BUFFER_BYTES {
                return Ok(tail.reading(None, output.timed_out));
            }
        } else if output.is_empty() {
            // A daemon that passes the read on to a worker answers at once.
            time::sleep(READ_INTERVAL.min(left)).await;
        }
    }
}

pub(crate) async fn signal(
    client: &Client,
    instance: InstanceId,
    request: RequestId,
    signal: Signal,
) -> Result<()> {
    let route = route::instance_exec_signal(instance, request);
    let request = SignalRequest {
        expected_attempt: None,
        signal,
    };
    let _: GuestResult = client.post(&route, &request).await?;
    Ok(())
}

// Runs a command from its start to its exit on a connection of its own, with
// all of its standard input. It can write more than a sandbox keeps.
pub(crate) async fn run(
    client: &Client,
    instance: &Instance,
    command: Command,
    stdin: Option<Vec<u8>>,
    keep: usize,
) -> Result<Reading> {
    let request = RequestId::new();
    let start = accept(instance, request, command, stdin.is_some())?;
    exec::start(client, instance.id, &start).await?;
    let stream = exec::open(client, instance.id, instance.attempt, request, 0).await?;
    let (mut reader, mut writer) = split(stream);
    if let Some(stdin) = stdin {
        for chunk in stdin.chunks(CHUNK) {
            let bytes = chunk.to_vec();
            net::write_frame(&mut writer, &Input::Data { bytes }).await?;
        }

        net::write_frame(&mut writer, &Input::Eof).await?;
    }

    let mut tail = Tail::new(keep, 0);
    loop {
        match net::read_frame::<Event>(&mut reader).await? {
            Event::Data { stderr, bytes, .. } => tail.push(stderr, &bytes),
            Event::Gap { offset } => tail.skip_to(offset),
            Event::Exit { outcome, timed_out } => {
                return Ok(tail.reading(Some(outcome), timed_out));
            }
            Event::Error { message } => return Err(Error::internal(message)),
            Event::Rejected { reason } => {
                return Err(Error::conflict(format!(
                    "the command's output was refused: {reason:?}"
                )));
            }
            Event::Attached => {}
        }
    }
}
