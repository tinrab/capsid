use std::{
    fmt::Display,
    io::{self, Write},
    process::ExitCode,
    time::{Duration, Instant},
};

use capsid_attachment::LOG_WAIT_TIMEOUT;
use capsid_client::{Client, Query};
use capsid_core::{len_u64, millis};
use capsid_error::{Error, Result};
use capsid_model::{
    Attempt, AttemptId, Instance, InstanceId, ObservedState, RequestId, api::route,
};
use capsid_protocol::{GuestResult, LOG_RETENTION_BYTES};
use clap::Args;
use tokio::{
    signal::unix::{SignalKind, signal},
    time,
};

use crate::{
    exit,
    instance::{
        Change, change,
        group_logs::{self, Target},
        startup_error,
        terminal::{self, OutputEvent, Sink},
    },
    output::{self, Output},
    wait,
};

#[derive(Args)]
pub(crate) struct LogsArgs {
    #[arg(help = "An instance, or function/NAME or service/NAME for all of its sandboxes")]
    target: Target,

    #[arg(long, help = "Print this attempt's output; the last one's by default")]
    attempt: Option<AttemptId>,

    #[arg(short = 'f', long, help = "Keep printing the output as it is written")]
    follow: bool,

    #[arg(long, default_value_t = 0, help = "Start at this byte")]
    offset: u64,

    #[arg(long, help = "Print the VM's serial console instead")]
    serial: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct Follow {
    pub(crate) offset: u64,

    pub(crate) serial: bool,

    pub(crate) stop_on_interrupt: bool,

    pub(crate) attempt: Option<AttemptId>,

    pub(crate) sink: Sink,

    pub(crate) output: Output,
}

// The output that one attempt wrote, or its serial console.
#[derive(Clone, Copy)]
pub(crate) struct Log {
    pub(crate) instance: InstanceId,

    pub(crate) attempt: AttemptId,

    pub(crate) serial: bool,
}

pub(crate) struct Page {
    // Where the bytes end and the next page starts.
    pub(crate) next: u64,

    // What the offset named is gone, so the page starts after it.
    pub(crate) truncated: bool,

    pub(crate) bytes: Vec<u8>,
}

impl Log {
    // What the log holds from `offset`; the worker waits up to `wait` for
    // more when it holds nothing.
    pub(crate) async fn read(self, client: &Client, offset: u64, wait: Duration) -> Result<Page> {
        let path = Query::new(route::instance_logs(self.instance))
            .with("offset", offset)
            .with("serial", self.serial)
            .with("attempt", self.attempt)
            .with("wait_ms", millis(wait))
            .into_path();
        match client.get(&path).await? {
            GuestResult::Logs {
                next,
                truncated,
                bytes,
                ..
            } => Ok(Page {
                next,
                truncated,
                bytes,
            }),
            _ => Err(Error::internal("unexpected log response")),
        }
    }
}

pub(crate) async fn run(args: LogsArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let Target::Instance(target) = &args.target else {
        if args.attempt.is_some() || args.offset > 0 || args.serial {
            return Err(Error::invalid(
                "--attempt, --offset, and --serial are for the logs of one instance",
            ));
        }
        return group_logs::run(client, &args.target, args.follow, output).await;
    };
    let sink = Sink::of(output);
    if args.follow {
        let options = Follow {
            offset: args.offset,
            serial: args.serial,
            stop_on_interrupt: false,
            attempt: args.attempt,
            sink,
            output,
        };
        return follow(client, target, options).await;
    }

    let instance: Instance = client.get(&route::instance(target)).await?;
    let log = Log {
        instance: instance.id,
        attempt: args.attempt.unwrap_or(instance.attempt),
        serial: args.serial,
    };
    let mut offset = args.offset;
    let mut read = 0;
    while read < LOG_RETENTION_BYTES {
        let page = log.read(client, offset, Duration::ZERO).await?;
        print(&page, sink)?;
        if page.bytes.is_empty() {
            break;
        }

        offset = page.next;
        read += page.bytes.len();
    }
    Ok(ExitCode::SUCCESS)
}

fn print(page: &Page, sink: Sink) -> Result<()> {
    if page.truncated {
        eprintln!("log history was truncated before the requested offset");
    }

    match sink {
        Sink::Events if page.bytes.is_empty() => {}
        Sink::Events => {
            let offset = page.next - len_u64(page.bytes.len());
            terminal::write_event(
                &mut output::stdout(),
                &OutputEvent::data(false, offset, page.bytes.clone()),
            )?;
        }
        Sink::Streams => {
            let mut stdout = output::stdout();
            stdout.write_all(&page.bytes)?;
            stdout.flush()?;
        }
        Sink::Stderr => io::stderr().write_all(&page.bytes)?,
    }
    Ok(())
}

// Prints an attempt's output until it ends and returns its exit status. An
// interrupt either stops the instance or only ends the command.
// `target` is a selector or an instance ID.
pub(crate) async fn follow(
    client: &Client,
    target: impl Display,
    options: Follow,
) -> Result<ExitCode> {
    let instance: Instance = client.get(&route::instance(target)).await?;
    let log = Log {
        instance: instance.id,
        attempt: options.attempt.unwrap_or(instance.attempt),
        serial: options.serial,
    };
    let mut offset = options.offset;
    let mut interrupt = signal(SignalKind::interrupt())?;
    loop {
        // The worker answers when there is more output or the attempt ends.
        let started = Instant::now();
        let page = tokio::select! {
            page = log.read(client, offset, LOG_WAIT_TIMEOUT) => Some(page?),
            _ = interrupt.recv() => None,
        };
        let Some(page) = page else {
            if !options.stop_on_interrupt {
                return Ok(ExitCode::SUCCESS);
            }

            change(
                client,
                log.instance,
                Change::Stop,
                RequestId::new(),
                Some(log.attempt),
                options.output,
            )
            .await?;
            continue;
        };
        print(&page, options.sink)?;
        offset = page.next;
        let record: Attempt = client
            .get(&route::instance_attempt(log.instance, log.attempt))
            .await?;
        match record.observed {
            ObservedState::Stopped { outcome } => {
                drain(client, log, offset, options.sink).await?;
                return Ok(outcome.map_or_else(|| ExitCode::from(exit::NO_OUTCOME), exit::outcome));
            }
            interrupted @ ObservedState::Interrupted { .. } => {
                drain(client, log, offset, options.sink).await?;
                return Err(Error::internal(interrupted.to_string()));
            }
            ObservedState::Failed {
                stage,
                reason,
                category,
            } => return Err(startup_error(stage, &reason, category)),
            ObservedState::Unknown { reason } => {
                return Err(Error::internal(format!(
                    "execution outcome unknown: {reason}"
                )));
            }
            ObservedState::Removed => {
                return Err(Error::conflict(
                    "instance was removed; retained logs and application outcome are unavailable",
                ));
            }
            _ => {}
        }

        // The controller hears of the end a moment after the worker.
        if page.bytes.is_empty() && started.elapsed() < LOG_WAIT_TIMEOUT {
            time::sleep(wait::POLL_INTERVAL).await;
        }
    }
}

async fn drain(client: &Client, log: Log, mut offset: u64, sink: Sink) -> Result<()> {
    loop {
        let page = log.read(client, offset, Duration::ZERO).await?;
        print(&page, sink)?;
        if page.next == offset || page.bytes.is_empty() {
            return Ok(());
        }

        offset = page.next;
    }
}
