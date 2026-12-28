use std::time::Duration;

use capsid_client::Client;
use capsid_core::{len_u64, millis};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{Instance, RequestId, api::ExecRequest};
use capsid_protocol::{
    ExecOverrides, ExitOutcome,
    session::{self, CHUNK, Event, Input},
};
use serde::Serialize;
use tokio::io::split;

use crate::{cli::parse, instance::exec};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) const MAX_TIMEOUT: Duration = Duration::from_secs(600);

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
    pub(crate) exit: ExitOutcome,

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
struct Tail {
    keep: usize,

    bytes: Vec<u8>,

    dropped: u64,
}

impl Tail {
    fn new(keep: usize) -> Self {
        Self {
            keep,
            bytes: Vec::new(),
            dropped: 0,
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
        let over = self.bytes.len().saturating_sub(self.keep);
        if over > 0 {
            self.bytes.drain(..over);
            self.dropped += len_u64(over);
        }
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.bytes).into_owned()
    }
}

// Runs the command in the sandbox's current attempt, without a terminal.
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
    let start = ExecRequest {
        expected_attempt: Some(instance.attempt),
        request_id: request,
        argv: command.argv,
        overrides,
        bundles: Vec::new(),
        options: session::Options {
            stdin: command.stdin.is_some(),
            tty: false,
            timeout_ms: Some(millis(command.timeout)),
        },
        initial_size: None,
    };
    exec::start(client, instance.id, &start).await?;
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
    let mut seen = 0;
    let mut lost = 0;
    let (exit, timed_out) = loop {
        match net::read_frame::<Event>(&mut reader).await? {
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
            Event::Exit { outcome, timed_out } => break (outcome, timed_out),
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
