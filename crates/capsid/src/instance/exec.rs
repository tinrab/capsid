use std::{
    io::{self, IsTerminal as _},
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Attachment, Client, Query};
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, InstanceId, RequestId, Selector,
    api::{ExecRequest, SignalRequest, route},
    bundle,
};
use capsid_protocol::{ExecOverrides, GuestResult, Signal, session};
use clap::Args;
use serde::Serialize;
use tokio::time;

use crate::{
    cli::{RequestArgs, parse},
    instance::terminal::{Ended, Printer, Sink, Terminal},
    output::Output,
};

const READ_INTERVAL: Duration = Duration::from_millis(50);

// The daemon holds a read this long while the command writes nothing.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Args)]
pub(crate) struct ExecArgs {
    target: Selector,

    #[arg(long, help = "Run only while this attempt runs")]
    attempt: Option<AttemptId>,

    #[arg(short = 'i', long, help = "Pass standard input on to the command")]
    interactive: bool,

    #[arg(short = 't', long, help = "Give the command a terminal")]
    tty: bool,

    #[arg(
        long,
        default_value_t = 0,
        help = "Skip this many bytes of the command's output"
    )]
    output_offset: u64,

    #[arg(
        short = 'd',
        long,
        conflicts_with_all = ["interactive", "tty", "attach"],
        help = "Return once the command started; --attach goes back to it"
    )]
    detach: bool,

    #[arg(long, value_name = "REQUEST_ID", conflicts_with_all = ["interactive", "tty", "bundles"], help = "Go back to the command that this request started")]
    attach: Option<RequestId>,

    #[arg(
        long,
        requires = "attach",
        help = "Send the attached command this signal, such as TERM or 15"
    )]
    signal: Option<Signal>,

    #[arg(
        short = 'w',
        long = "workdir",
        value_name = "PATH",
        help = "The directory the command starts in"
    )]
    working_directory: Option<String>,

    #[arg(short = 'u', long, help = "The user the command runs as")]
    user: Option<String>,

    #[arg(
        short = 'e',
        long = "env",
        value_name = "NAME=VALUE",
        help = "A variable for the command; repeat for several"
    )]
    environment: Vec<String>,

    #[arg(
        long,
        value_name = "DURATION",
        value_parser = parse::duration,
        conflicts_with = "attach",
        help = "End the command after this long, such as 30s, with SIGTERM and 10s later with SIGKILL"
    )]
    timeout: Option<Duration>,

    #[arg(
        long = "bundle",
        value_name = "ID:/TARGET",
        help = "Give the command this bundle first; repeat for several"
    )]
    bundles: Vec<bundle::Mount>,

    #[command(flatten)]
    request: RequestArgs,

    #[arg(last = true, required_unless_present = "attach")]
    argv: Vec<String>,
}

struct Selected {
    instance: InstanceId,

    attempt: AttemptId,

    request: RequestId,
}

#[derive(Serialize)]
struct Detached {
    instance: InstanceId,

    attempt: AttemptId,

    request: RequestId,
}

pub(crate) async fn run(args: ExecArgs, client: &Client, output: Output) -> Result<ExitCode> {
    if args.tty && output.json {
        return Err(Error::invalid(
            "--json reports output as events and cannot use -t",
        ));
    }

    bundle::Mount::validate_all(&args.bundles)?;
    let mut overrides = ExecOverrides {
        user: args.user,
        working_directory: args.working_directory,
        environment: Default::default(),
    };
    overrides.validate()?;
    overrides.environment = parse::variables("--env", args.environment)?;
    // A sleeping sandbox wakes first, so the command runs in the attempt it
    // wakes in.
    let instance: Instance = client
        .post_empty(&route::instance_wake(&args.target))
        .await?;
    if let Some(request) = args.attach {
        let selected = Selected {
            instance: instance.id,
            attempt: args.attempt.unwrap_or(instance.attempt),
            request,
        };
        if let Some(signal) = args.signal {
            let request = SignalRequest {
                expected_attempt: Some(selected.attempt),
                signal,
            };
            let _: GuestResult = client
                .post(
                    &route::instance_exec_signal(selected.instance, selected.request),
                    &request,
                )
                .await?;
        }

        let terminal = Terminal::prepare(false, false)?.sink(Sink::of(output));
        return reattach(client, &selected, terminal, args.output_offset)
            .await?
            .code();
    }

    let attempt = args.attempt.unwrap_or(instance.attempt);
    // A detached exec prints its request on stdout instead.
    let request = if args.detach {
        args.request.resolve()
    } else {
        args.request
            .announce_with("exec", &format!("attempt {attempt}"), output)
    };
    let selected = Selected {
        instance: instance.id,
        attempt,
        request,
    };

    let options = session::Options {
        stdin: args.interactive,
        tty: args.tty,
        timeout_ms: args.timeout.map(millis),
    };
    let terminal = Terminal::prepare(args.interactive, args.tty)?.sink(Sink::of(output));
    let request = ExecRequest {
        expected_attempt: Some(selected.attempt),
        request_id: selected.request,
        argv: args.argv,
        overrides,
        bundles: args.bundles,
        options,
        initial_size: terminal.size()?,
    };
    if args.detach {
        start(client, selected.instance, &request).await?;
        let detached = Detached {
            instance: selected.instance,
            attempt: selected.attempt,
            request: selected.request,
        };
        output.line(&detached, detached.request)?;
        return Ok(ExitCode::SUCCESS);
    }

    start(client, selected.instance, &request).await?;
    reattach(client, &selected, terminal, args.output_offset)
        .await?
        .code()
}

// An interactive command on the terminal of the caller.
pub(crate) async fn terminal(
    client: &Client,
    instance: &Instance,
    argv: Vec<String>,
) -> Result<ExitCode> {
    let selected = Selected {
        instance: instance.id,
        attempt: instance.attempt,
        request: RequestId::new(),
    };
    // A script that runs one command has no terminal to give.
    let tty = io::stdin().is_terminal() && io::stdout().is_terminal();
    let options = session::Options {
        stdin: true,
        tty,
        timeout_ms: None,
    };
    let terminal = Terminal::prepare(true, tty)?;
    attach(client, selected, terminal, argv, options)
        .await?
        .code()
}

// Starts a command, which `open` streams and `follow` reads.
pub(crate) async fn start(
    client: &Client,
    instance: InstanceId,
    request: &ExecRequest,
) -> Result<()> {
    let result: GuestResult = client
        .post(&route::instance_exec(instance), request)
        .await?;
    match result {
        GuestResult::Exec { .. } => Ok(()),
        _ => Err(Error::unexpected_reply("the sandbox's agent")),
    }
}

// The stream of a started command, with its output from `offset`.
pub(crate) async fn open(
    client: &Client,
    instance: InstanceId,
    attempt: AttemptId,
    request: RequestId,
    offset: u64,
) -> Result<Attachment> {
    let path = Query::new(route::instance_exec_attach(instance, request))
        .with("offset", offset)
        .with("attempt", attempt)
        .into_path();
    Ok(client.attach_exec(&path).await?)
}

async fn reattach(
    client: &Client,
    selected: &Selected,
    terminal: Terminal,
    offset: u64,
) -> Result<Ended> {
    let stream = open(
        client,
        selected.instance,
        selected.attempt,
        selected.request,
        offset,
    )
    .await?;
    terminal.run(stream, offset).await
}

async fn attach(
    client: &Client,
    selected: Selected,
    terminal: Terminal,
    argv: Vec<String>,
    options: session::Options,
) -> Result<Ended> {
    let request = ExecRequest {
        expected_attempt: Some(selected.attempt),
        request_id: selected.request,
        argv,
        overrides: ExecOverrides::default(),
        bundles: Vec::new(),
        options,
        initial_size: terminal.size()?,
    };
    start(client, selected.instance, &request).await?;
    reattach(client, &selected, terminal, 0).await
}

// Follows a command that `output_path` reads, a route that takes `offset` and
// `wait_ms`, from its first output to its exit.
pub(crate) async fn follow(
    client: &Client,
    output_path: Query,
    first: GuestResult,
    output: Output,
) -> Result<ExitCode> {
    let output_path = output_path.with("wait_ms", millis(READ_TIMEOUT));
    let mut printer = Printer::new(Sink::of(output), 0);
    let mut result = first;
    loop {
        let GuestResult::Exec { output } = result else {
            return Err(Error::unexpected_reply("the sandbox's agent"));
        };
        let idle = output.is_empty();
        if let Some(ended) = printer.page(output)? {
            return ended.code();
        }

        // A daemon that passes the read on to a worker answers at once.
        if idle {
            time::sleep(READ_INTERVAL).await;
        }

        let path = output_path.clone().with("offset", printer.offset);
        result = client.get(&path.into_path()).await?;
    }
}

// Runs `argv` in an instance's current attempt with its output streamed to
// stderr, so that stdout keeps what the CLI prints of its own.
pub(crate) async fn streamed(
    client: &Client,
    instance: &Instance,
    argv: Vec<String>,
    timeout: Option<Duration>,
) -> Result<Ended> {
    let selected = Selected {
        instance: instance.id,
        attempt: instance.attempt,
        request: RequestId::new(),
    };
    let options = session::Options {
        timeout_ms: timeout.map(millis),
        ..session::Options::default()
    };
    let terminal = Terminal::prepare(false, false)?.sink(Sink::Stderr);
    attach(client, selected, terminal, argv, options).await
}
