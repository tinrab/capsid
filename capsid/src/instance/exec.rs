use std::{
    io::{self, IsTerminal as _, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::{Attachment, Client, Query};
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Instance, InstanceId, RequestId, Selector,
    api::{ExecRequest, ExecSessionRequest, route},
    bundle,
};
use capsid_protocol::{ExecOverrides, ExecState, GuestResult, Signal, VERSION, session};
use clap::Args;
use serde::Serialize;
use tokio::time::{self, Instant};

use crate::{
    cli::{RequestArgs, parse},
    exit,
    instance::terminal::{self, Sink, Terminal},
    output::{self, Output},
    wait,
};

const STATUS_INTERVAL: Duration = Duration::from_millis(50);

// The daemon holds a status request this long while the command runs.
const STATUS_TIMEOUT: Duration = Duration::from_secs(5);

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
        conflicts_with_all = ["interactive", "tty", "bundles", "attach"],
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

    #[arg(long = "bundle", conflicts_with_all = ["interactive", "tty"], value_name = "ID:/TARGET", help = "Give the command this bundle first; repeat for several")]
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

struct Session {
    terminal: Terminal,

    options: session::Options,

    offset: u64,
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

    // Bundles are delivered before a captured command; every other command
    // streams, so its output is not cut to the captured limit.
    let captures = !args.bundles.is_empty();
    if captures && args.output_offset != 0 {
        return Err(Error::invalid(
            "--output-offset does not apply with --bundle",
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
        let terminal = Terminal::prepare(false, false)?
            .sink(Sink::of(output))
            .signal(args.signal.map(Signal::number));
        return reattach(client, &selected, terminal, args.output_offset).await;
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

    if captures {
        return captured(client, selected, args.argv, overrides, args.bundles, output).await;
    }

    let options = session::Options {
        stdin: args.interactive,
        tty: args.tty,
    };
    let terminal = Terminal::prepare(args.interactive, args.tty)?.sink(Sink::of(output));
    let exec = Session {
        terminal,
        options,
        offset: args.output_offset,
    };
    if args.detach {
        let request = session_request(&selected, &exec, args.argv, overrides)?;
        start(client, selected.instance, &request).await?;
        let detached = Detached {
            instance: selected.instance,
            attempt: selected.attempt,
            request: selected.request,
        };
        output.line(&detached, detached.request)?;
        return Ok(ExitCode::SUCCESS);
    }

    attach(client, selected, exec, args.argv, overrides).await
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
    let options = session::Options { stdin: true, tty };
    let exec = Session {
        terminal: Terminal::prepare(true, tty)?,
        options,
        offset: 0,
    };
    attach(client, selected, exec, argv, ExecOverrides::default()).await
}

fn session_request(
    selected: &Selected,
    exec: &Session,
    argv: Vec<String>,
    overrides: ExecOverrides,
) -> Result<ExecSessionRequest> {
    Ok(ExecSessionRequest {
        expected_attempt: Some(selected.attempt),
        request_id: selected.request,
        argv,
        overrides,
        options: exec.options,
        initial_size: exec.terminal.size()?,
    })
}

// Starts a command whose output `open` streams.
pub(crate) async fn start(
    client: &Client,
    instance: InstanceId,
    request: &ExecSessionRequest,
) -> Result<()> {
    let result: GuestResult = client
        .post(&route::instance_exec_sessions(instance), request)
        .await?;
    match result {
        GuestResult::ExecSession { version } if version == VERSION => Ok(()),
        _ => Err(Error::unsupported(
            "unsupported streaming exec response; command was not rerun",
        )),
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
    let path = Query::new(route::instance_exec_session_attach(instance, request))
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
) -> Result<ExitCode> {
    let stream = open(
        client,
        selected.instance,
        selected.attempt,
        selected.request,
        offset,
    )
    .await?;
    Ok(exit::outcome(terminal.run(stream, offset).await?))
}

async fn attach(
    client: &Client,
    selected: Selected,
    exec: Session,
    argv: Vec<String>,
    overrides: ExecOverrides,
) -> Result<ExitCode> {
    let request = session_request(&selected, &exec, argv, overrides)?;
    start(client, selected.instance, &request).await?;
    reattach(client, &selected, exec.terminal, exec.offset).await
}

async fn captured(
    client: &Client,
    selected: Selected,
    argv: Vec<String>,
    overrides: ExecOverrides,
    bundles: Vec<bundle::Mount>,
    output: Output,
) -> Result<ExitCode> {
    let request = ExecRequest {
        expected_attempt: Some(selected.attempt),
        request_id: selected.request,
        argv,
        overrides,
        bundles,
    };
    let first: GuestResult = client
        .post(&route::instance_exec(selected.instance), &request)
        .await?;
    let status = Query::new(route::instance_exec_status(
        selected.instance,
        selected.request,
    ))
    .with("attempt", selected.attempt);
    finish(client, status, first, selected.request, output).await
}

// Follows a captured command from its first result to its exit, asking
// `status`, a status route that takes `wait_ms`, while it runs, then writes its
// output and returns its exit code.
pub(crate) async fn finish(
    client: &Client,
    status: Query,
    first: GuestResult,
    request: RequestId,
    output: Output,
) -> Result<ExitCode> {
    let status = status.with("wait_ms", millis(STATUS_TIMEOUT)).into_path();
    let mut observed = wait::Observed::new(client, status, first);
    let mut asked = Instant::now();
    loop {
        let result = observed.next().await?;
        // A daemon that answers at once, such as one relaying to a worker,
        // is asked again only after the interval.
        let pause = (asked + STATUS_INTERVAL).saturating_duration_since(Instant::now());
        match result {
            GuestResult::Exec {
                state: ExecState::Running,
            } => {
                time::sleep(pause).await;
                asked = Instant::now();
            }
            GuestResult::Exec {
                state:
                    ExecState::Exited {
                        outcome,
                        stdout,
                        stderr,
                        truncated,
                    },
            } => {
                if output.json {
                    let mut out = output::stdout();
                    for (stderr, bytes) in [(false, stdout), (true, stderr)] {
                        if !bytes.is_empty() {
                            terminal::write_event(
                                &mut out,
                                &terminal::OutputEvent::data(stderr, 0, bytes),
                            )?;
                        }
                    }

                    terminal::write_event(&mut out, &terminal::OutputEvent::Exit { outcome })?;
                } else {
                    output::stdout().write_all(&stdout)?;
                    io::stderr().write_all(&stderr)?;
                }

                if truncated {
                    output.progress("exec output exceeded retained history and was truncated");
                }
                return Ok(exit::outcome(outcome));
            }
            GuestResult::Exec {
                state: ExecState::Unknown,
            } => {
                return Err(Error::internal(format!(
                    "exec {request} outcome is unknown; it was not rerun"
                )));
            }
            _ => return Err(Error::internal("unexpected exec response")),
        }
    }
}

// Runs `argv` in an instance's current attempt with its output streamed to
// stderr, so that stdout keeps what the command prints of its own, and
// returns its exit code.
pub(crate) async fn streamed(
    client: &Client,
    instance: &Instance,
    argv: Vec<String>,
) -> Result<ExitCode> {
    let selected = Selected {
        instance: instance.id,
        attempt: instance.attempt,
        request: RequestId::new(),
    };
    let exec = Session {
        terminal: Terminal::prepare(false, false)?.sink(Sink::Stderr),
        options: session::Options {
            stdin: false,
            tty: false,
        },
        offset: 0,
    };
    attach(client, selected, exec, argv, ExecOverrides::default()).await
}
