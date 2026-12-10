use std::{
    fmt::Display,
    io::Write,
    process::ExitCode,
    time::{Duration, Instant},
};

use capsid_attachment::MAX_LOG_WAIT as FOLLOW_WAIT;
use capsid_client::Client;
use capsid_core::millis;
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
    },
    output::{self, Output},
    wait,
};

#[derive(Args)]
pub(crate) struct LogsArgs {
    #[arg(help = "An instance, or function/NAME or service/NAME for all of its sandboxes")]
    target: Target,

    #[arg(long)]
    attempt: Option<AttemptId>,

    #[arg(short = 'f', long)]
    follow: bool,

    #[arg(long, default_value_t = 0)]
    offset: u64,

    #[arg(long)]
    serial: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct Follow {
    pub(crate) offset: u64,
    pub(crate) serial: bool,
    pub(crate) stop_on_interrupt: bool,
    pub(crate) attempt: Option<AttemptId>,
    pub(crate) output: Output,
}

struct Page {
    next: u64,
    count: usize,
}

pub(crate) async fn run(args: LogsArgs, client: &Client) -> Result<ExitCode> {
    let Target::Instance(target) = &args.target else {
        if args.attempt.is_some() || args.offset > 0 || args.serial {
            return Err(Error::invalid(
                "--attempt, --offset, and --serial are for the logs of one instance",
            ));
        }
        return group_logs::run(client, &args.target, args.follow).await;
    };
    if args.follow {
        let options = Follow {
            offset: args.offset,
            serial: args.serial,
            stop_on_interrupt: false,
            attempt: args.attempt,
            output: Output { json: false },
        };
        return follow(client, target, options).await;
    }

    let instance: Instance = client.get(&route::instance(target)).await?;
    let attempt = args.attempt.unwrap_or(instance.attempt);
    let mut offset = args.offset;
    let mut read = 0;
    while read < LOG_RETENTION_BYTES {
        let page = print(
            client,
            instance.id,
            offset,
            args.serial,
            attempt,
            Duration::ZERO,
        )
        .await?;
        if page.count == 0 {
            break;
        }

        offset = page.next;
        read += page.count;
    }
    Ok(ExitCode::SUCCESS)
}

async fn print(
    client: &Client,
    instance: InstanceId,
    offset: u64,
    serial: bool,
    attempt: AttemptId,
    wait: Duration,
) -> Result<Page> {
    let result: GuestResult = client
        .get(&format!(
            "{}?offset={offset}&serial={serial}&attempt={attempt}&wait_ms={}",
            route::instance_logs(instance),
            millis(wait)
        ))
        .await?;
    let GuestResult::Logs {
        next_offset,
        truncated,
        bytes,
        ..
    } = result
    else {
        return Err(Error::internal("unexpected log response"));
    };
    if truncated {
        eprintln!("log history was truncated before the requested offset");
    }

    let mut stdout = output::stdout();
    stdout.write_all(&bytes)?;
    stdout.flush()?;
    Ok(Page {
        next: next_offset,
        count: bytes.len(),
    })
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
    let attempt = options.attempt.unwrap_or(instance.attempt);
    let mut offset = options.offset;
    let mut interrupt = signal(SignalKind::interrupt())?;
    loop {
        // The worker answers when there is more output or the attempt ends.
        let started = Instant::now();
        let reading = print(
            client,
            instance.id,
            offset,
            options.serial,
            attempt,
            FOLLOW_WAIT,
        );
        let page = tokio::select! {
            page = reading => Some(page?),
            _ = interrupt.recv() => None,
        };
        let Some(page) = page else {
            if !options.stop_on_interrupt {
                return Ok(ExitCode::SUCCESS);
            }

            change(
                client,
                instance.id,
                Change::Stop,
                RequestId::new(),
                Some(attempt),
                options.output,
            )
            .await?;
            continue;
        };
        offset = page.next;
        let record: Attempt = client
            .get(&route::instance_attempt(instance.id, attempt))
            .await?;
        match record.observed {
            ObservedState::Stopped { outcome } => {
                drain(client, instance.id, offset, options.serial, attempt).await?;
                return Ok(outcome.map_or_else(|| ExitCode::from(exit::NO_OUTCOME), exit::outcome));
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
        if page.count == 0 && started.elapsed() < FOLLOW_WAIT {
            time::sleep(wait::INTERVAL).await;
        }
    }
}

async fn drain(
    client: &Client,
    instance: InstanceId,
    mut offset: u64,
    serial: bool,
    attempt: AttemptId,
) -> Result<()> {
    loop {
        let page = print(client, instance, offset, serial, attempt, Duration::ZERO).await?;
        if page.next == offset || page.count == 0 {
            return Ok(());
        }

        offset = page.next;
    }
}
