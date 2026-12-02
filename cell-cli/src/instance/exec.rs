use std::{
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

use cell::error::{Error, Result};
use cell_client::Client;
use cell_model::{
    AttemptId, Instance, InstanceId, RequestId,
    api::{ExecRequest, ExecSessionRequest, route},
    bundle,
};
use cell_protocol::{ExecOverrides, ExecState, GuestResult, session};
use clap::Args;

use super::{create, path, terminal::Terminal};
use crate::{cli::RequestArgs, exit, output, wait};

const STATUS_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Args)]
pub(crate) struct ExecArgs {
    target: String,

    #[arg(long)]
    attempt: Option<AttemptId>,

    #[arg(short = 'i', long)]
    interactive: bool,

    #[arg(short = 't', long)]
    tty: bool,

    #[arg(long, default_value_t = 0)]
    output_offset: u64,

    #[arg(short = 'w', long = "workdir")]
    working_directory: Option<String>,

    #[arg(short = 'u', long)]
    user: Option<String>,

    #[arg(short = 'e', long = "env")]
    environment: Vec<String>,

    #[arg(long = "bundle", conflicts_with_all = ["interactive", "tty"])]
    bundles: Vec<bundle::Mount>,

    #[command(flatten)]
    request: RequestArgs,

    #[arg(last = true, required = true)]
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

pub(crate) async fn run(args: ExecArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let instance: Instance = client.get(&path(&args.target)?).await?;
    let mut overrides = ExecOverrides {
        user: args.user,
        working_directory: args.working_directory,
        environment: Default::default(),
    };
    overrides.validate()?;
    overrides.environment = create::environment(args.environment)?;
    let selected = Selected {
        instance: instance.id,
        attempt: args.attempt.unwrap_or(instance.attempt),
        request: args.request.resolve(),
    };
    if !json {
        eprintln!(
            "exec request {} attempt {}",
            selected.request, selected.attempt
        );
    }

    if args.interactive || args.tty {
        let options = session::Options {
            stdin: args.interactive,
            tty: args.tty,
        };
        let terminal = Terminal::prepare(args.interactive, args.tty)?;
        let exec = Session {
            terminal,
            options,
            offset: args.output_offset,
        };
        return attach(client, selected, exec, args.argv, overrides).await;
    }

    if args.output_offset != 0 {
        return Err(Error::invalid("--output-offset requires -i or -t"));
    }

    bundle::Mount::validate_all(&args.bundles)?;
    captured(client, selected, args.argv, overrides, args.bundles).await
}

async fn attach(
    client: &Client,
    selected: Selected,
    exec: Session,
    argv: Vec<String>,
    overrides: ExecOverrides,
) -> Result<ExitCode> {
    let Session {
        terminal,
        options,
        offset,
    } = exec;
    let request = ExecSessionRequest {
        expected_attempt: Some(selected.attempt),
        request_id: selected.request,
        argv,
        overrides,
        options,
        initial_size: terminal.size()?,
    };
    let result: GuestResult = client
        .post(&route::instance_exec_sessions(selected.instance), &request)
        .await?;
    match result {
        GuestResult::ExecSession { version } if version == cell_protocol::VERSION => {}
        GuestResult::Error { message } => return Err(Error::internal(message)),
        _ => {
            return Err(Error::unsupported(
                "unsupported streaming exec response; command was not rerun",
            ));
        }
    }

    let stream = client
        .attach_exec(&format!(
            "{}?offset={offset}&attempt={}",
            route::instance_exec_session_attach(selected.instance, selected.request),
            selected.attempt
        ))
        .await?;
    Ok(exit::outcome(terminal.run(stream, offset).await?))
}

async fn captured(
    client: &Client,
    selected: Selected,
    argv: Vec<String>,
    overrides: ExecOverrides,
    bundles: Vec<bundle::Mount>,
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
    let status = format!(
        "{}?attempt={}",
        route::instance_exec_status(selected.instance, selected.request),
        selected.attempt
    );
    let mut observed = wait::Observed::new(client, status, first);
    loop {
        match observed.next().await? {
            GuestResult::Exec {
                state: ExecState::Running,
            } => tokio::time::sleep(STATUS_INTERVAL).await,
            GuestResult::Exec {
                state:
                    ExecState::Exited {
                        outcome,
                        stdout,
                        stderr,
                        truncated,
                    },
            } => {
                output::stdout().write_all(&stdout)?;
                io::stderr().write_all(&stderr)?;
                if truncated {
                    eprintln!("exec output exceeded retained history and was truncated");
                }
                return Ok(exit::outcome(outcome));
            }
            GuestResult::Exec {
                state: ExecState::Unknown,
            } => {
                return Err(Error::internal(format!(
                    "exec {} outcome is unknown; it was not rerun",
                    selected.request
                )));
            }
            GuestResult::Error { message } => return Err(Error::internal(message)),
            _ => return Err(Error::internal("unexpected exec response")),
        }
    }
}
