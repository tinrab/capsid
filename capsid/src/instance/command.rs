use std::time::Duration;

use capsid_client::Client;
use capsid_core::{
    len_u64,
    units::{KIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{Instance, RequestId, api::ExecSessionRequest};
use capsid_protocol::{
    ExecOverrides, ExitOutcome,
    session::{self, CHUNK, Event, Input},
};
use serde::Serialize;
use tokio::{
    io::split,
    time::{self, Instant},
};

use crate::{cli::parse, exit, instance::exec};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(600);

// How long a command has to exit after SIGTERM; one that ignores it is left
// running, and the call returns without its exit.
const TERM_GRACE: Duration = Duration::from_secs(10);

// What a model gets of each stream: the end, where errors and results are.
pub(crate) const KEPT_BYTES: usize = bytes_usize(64 * KIB);

pub(crate) struct Command {
    pub(crate) argv: Vec<String>,

    pub(crate) workdir: Option<String>,

    pub(crate) user: Option<String>,

    pub(crate) env: Vec<String>,

    // All of the command's standard input; it has none without.
    pub(crate) stdin: Option<Vec<u8>>,

    pub(crate) timeout: Duration,

    // How much to keep of the end of each stream.
    pub(crate) keep: usize,
}

#[derive(Debug, Serialize)]
pub(crate) struct Finished {
    // None when the command outlasted its timeout and didn't exit on SIGTERM.
    pub(crate) exit: Option<ExitOutcome>,

    pub(crate) timed_out: bool,

    pub(crate) stdout: String,

    pub(crate) stderr: String,

    // Bytes cut from the start of each stream to fit.
    pub(crate) stdout_dropped: u64,

    pub(crate) stderr_dropped: u64,

    // Bytes of either stream that the guest stopped keeping before they were
    // read.
    pub(crate) lost: u64,
}

// The last bytes of one output stream.
pub(crate) struct Tail {
    keep: usize,

    bytes: Vec<u8>,

    dropped: u64,
}

impl Tail {
    pub(crate) fn new(keep: usize) -> Self {
        Self {
            keep,
            bytes: Vec::new(),
            dropped: 0,
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
        let over = self.bytes.len().saturating_sub(self.keep);
        if over > 0 {
            self.bytes.drain(..over);
            self.dropped += len_u64(over);
        }
    }

    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
}

// Runs the command in the sandbox's current attempt, without a terminal, and
// sends it SIGTERM when it outlasts its timeout.
pub(crate) async fn run(
    client: &Client,
    instance: &Instance,
    command: Command,
) -> Result<Finished> {
    let mut overrides = ExecOverrides {
        user: command.user,
        working_directory: command.workdir,
        environment: Default::default(),
    };
    overrides.validate()?;
    overrides.environment = parse::variables("env", command.env)?;
    let request = RequestId::new();
    let session = ExecSessionRequest {
        expected_attempt: Some(instance.attempt),
        request_id: request,
        argv: command.argv,
        overrides,
        options: session::Options {
            stdin: command.stdin.is_some(),
            tty: false,
        },
        initial_size: None,
    };
    exec::start(client, instance.id, &session).await?;
    let stream = exec::open(client, instance.id, instance.attempt, request, 0).await?;
    let (mut reader, mut writer) = split(stream);
    if let Some(stdin) = command.stdin {
        for chunk in stdin.chunks(CHUNK) {
            let bytes = chunk.to_vec();
            net::write_frame(&mut writer, &Input::Data { bytes }).await?;
        }

        net::write_frame(&mut writer, &Input::Eof).await?;
    }

    let mut stdout = Tail::new(command.keep);
    let mut stderr = Tail::new(command.keep);
    let mut deadline = Instant::now() + command.timeout;
    let mut timed_out = false;
    let mut seen = 0;
    let mut lost = 0;
    let exit = loop {
        let event = match time::timeout_at(deadline, net::read_frame::<Event>(&mut reader)).await {
            Ok(event) => event?,
            Err(_) if timed_out => break None,
            Err(_) => {
                timed_out = true;
                deadline = Instant::now() + TERM_GRACE;
                // The strongest signal the guest agent forwards to a command.
                let signal = Input::Signal {
                    signal: exit::SIGTERM,
                };
                net::write_frame(&mut writer, &signal).await?;
                continue;
            }
        };
        match event {
            Event::Data {
                offset,
                stderr: to_stderr,
                bytes,
            } => {
                seen = offset + len_u64(bytes.len());
                if to_stderr {
                    stderr.push(&bytes);
                } else {
                    stdout.push(&bytes);
                }
            }
            Event::Gap { offset } => {
                lost += offset.saturating_sub(seen);
                seen = seen.max(offset);
            }
            Event::Exit { outcome } => break Some(outcome),
            Event::Error { message } => return Err(Error::internal(message)),
            Event::Rejected { reason } => {
                return Err(Error::conflict(format!(
                    "the command's output was refused: {reason:?}"
                )));
            }
            Event::Attached => {}
        }
    };
    Ok(Finished {
        exit,
        timed_out,
        stdout: stdout.text(),
        stderr: stderr.text(),
        stdout_dropped: stdout.dropped,
        stderr_dropped: stderr.dropped,
        lost,
    })
}
