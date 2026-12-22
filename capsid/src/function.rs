use std::{
    collections::BTreeSet,
    io::{self, IsTerminal as _, Write as _},
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{
    len_u64, millis,
    units::{HOUR_MS, SECOND_MS},
};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, CallId, FunctionId, Name, RequestId, Selector,
    api::route,
    function::{
        Answer, AnswersRequest, Call, CallState, CancelRequest, DeployRequest, Format, Function,
        Inspection, MAX_WAIT_MS, NewCall, Outcome, Parameters, Part, PartRequest, Payload, Place,
        RollbackRequest, ScaleRequest, SendRequest, Spec, StepName, StreamPage, StreamRequest,
        SubmitRequest, Submitted, Summary,
    },
};
use capsid_protocol::GuestResult;
use clap::Subcommand;
use serde_json::{Map, Value, json};
use tokio::time::sleep;

use crate::{
    call_output::CallOutput,
    cli::{PlacementArgs, RequestArgs, TargetArgs, parse},
    conversion::to_usize,
    definition::read_definition,
    instance,
    output::{self, Output, Table},
};

const COPY_WAIT_MS: u64 = 2 * SECOND_MS;

// The main process of a sandbox that only a shell uses.
const IDLE_SCRIPT: &str = "trap 'exit 0' TERM INT; while :; do sleep 3600 & wait $!; done";

// Ends the sandbox of a shell whose client went away.
const MAX_SHELL_MS: u64 = 8 * HOUR_MS;

const FOLLOW_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a function, or give the one with the file's name a new revision")]
    Deploy {
        file: PathBuf,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "Remove the function unless it's deployed again within this time, such as 10m"
        )]
        lease: Option<Duration>,

        #[command(flatten)]
        placement: PlacementArgs,
    },

    Ls,

    Inspect(TargetArgs),

    #[command(about = "Change how many sandboxes a function has, until its next deploy")]
    Scale {
        target: Selector,

        #[arg(long, help = "The sandboxes that wait for calls")]
        warm: Option<u16>,

        #[arg(long, help = "The most sandboxes at the same time")]
        max: Option<u16>,
    },

    #[command(about = "Deploy an earlier revision again, the one before unless you name one")]
    Rollback {
        target: Selector,

        #[arg(long)]
        revision: Option<u32>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Call a function with JSON arguments and print what it returns")]
    Call {
        target: Selector,

        #[arg(help = "Positional arguments in JSON, such as 3, '\"text\"', or '[1, 2]'")]
        arguments: Vec<String>,

        #[arg(long = "arg", value_name = "NAME=JSON", help = "An argument by name")]
        named: Vec<String>,

        #[arg(
            long,
            conflicts_with_all = ["detach", "keep"],
            help = "Print what the function yields while it runs"
        )]
        stream: bool,

        #[arg(long, help = "The method to call, for a class of the Python SDK")]
        method: Option<String>,

        #[arg(
            long = "parameter",
            value_name = "NAME=VALUE",
            value_parser = parse::label,
            help = "A value that the sandbox is set up with; each set of values has its own"
        )]
        parameters: Vec<(String, String)>,

        #[arg(long, help = "Print the call's ID instead of waiting for its result")]
        detach: bool,

        #[arg(
            long,
            value_parser = parse::duration,
            help = "How long the result stays, up to 7 days; a day without it"
        )]
        keep: Option<Duration>,
    },

    #[command(about = "Wait for a call and print what it returns")]
    Result {
        call: CallId,
    },

    #[command(about = "Print what a call wrote")]
    Logs {
        call: CallId,

        #[arg(
            short = 'f',
            long,
            help = "Wait for the call to start, and go on until it ends"
        )]
        follow: bool,
    },

    #[command(about = "Stop a call")]
    Cancel {
        call: CallId,
    },

    #[command(about = "Send a call a message, which its wait of the same name receives")]
    Send {
        call: CallId,

        name: StepName,

        #[arg(
            help = "The message in JSON, such as '\"yes\"' or '{\"approved\": true}'; null without it"
        )]
        value: Option<String>,
    },

    #[command(
        about = "Open a shell in a new sandbox with a function's image, code, datasets, secrets, and GPU"
    )]
    Shell {
        target: Selector,

        #[arg(last = true, default_value = "/bin/sh")]
        argv: Vec<String>,
    },

    #[command(about = "Remove a function and stop its calls")]
    Rm(TargetArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy {
            file,
            lease,
            placement,
        } => {
            let mut spec: Spec = read_definition(&file)?;
            spec.launch.placement = placement.over(spec.launch.placement)?;
            let request = DeployRequest {
                spec,
                lease_ms: lease.map(millis),
            };
            let function: Function = client.post(route::FUNCTIONS, &request).await?;
            output.show(&function, |out| {
                writeln!(out, "{} revision {}", function.name, function.revision)
            })?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let inspection: Inspection = client.get(&route::function(&args.target)).await?;
            output.describe(&inspection)?;
        }
        Command::Scale { target, warm, max } => {
            if warm.is_none() && max.is_none() {
                return Err(Error::invalid("set --warm, --max, or both"));
            }

            let request = ScaleRequest {
                warm,
                max_sandboxes: max,
            };
            let path = route::function_scale(&target);
            let function: Function = client.post(&path, &request).await?;
            output.show(&function, |out| {
                writeln!(
                    out,
                    "{}: {} warm, at most {}",
                    function.name, function.warm, function.max_sandboxes
                )
            })?;
        }
        Command::Rollback {
            target,
            revision,
            request,
        } => {
            let request = RollbackRequest {
                request_id: request.announce("function rollback", output),
                revision,
            };
            let path = route::function_rollback(&target);
            let function: Function = client.post(&path, &request).await?;
            output.show(&function, |out| {
                writeln!(out, "{} revision {}", function.name, function.revision)
            })?;
        }
        Command::Call {
            target,
            arguments,
            named,
            stream,
            method,
            parameters,
            detach,
            keep,
        } => {
            let input = Payload {
                format: Format::Json,
                data: input(&arguments, &named, method.as_deref())?,
                parts: Vec::new(),
            };
            let id = CallId::new();
            let request = SubmitRequest {
                calls: vec![NewCall {
                    id,
                    input,
                    parameters: Parameters(parameters.into_iter().collect()),
                    stream,
                }],
                keep_ms: keep.map(millis),
                batch: detach,
            };
            let submitted: Submitted = client
                .post(&route::function_calls(&target), &request)
                .await?;
            if stream {
                return print_stream(client, submitted.function, id, output).await;
            }

            if detach {
                output.show(&json!({ "call": id }), |out| writeln!(out, "{id}"))?;
            } else {
                return finish(client, submitted.function, id, output).await;
            }
        }
        Command::Result { call } => {
            let record: Call = client.get(&route::call(call)).await?;
            return finish(client, record.function, call, output).await;
        }
        Command::Logs { call, follow } => logs(client, call, follow).await?,
        Command::Cancel { call } => {
            let record: Call = client.get(&route::call(call)).await?;
            let request = CancelRequest {
                calls: BTreeSet::from([call]),
            };
            let () = client
                .post(&route::function_cancel(record.function), &request)
                .await?;
        }
        Command::Send { call, name, value } => {
            let value = match value {
                Some(text) => serde_json::from_str::<Value>(&text).map_err(|error| {
                    Error::invalid(format!("{text} is not JSON; quote text as '\"{text}\"'"))
                        .with_source(error)
                })?,
                None => Value::Null,
            };
            let record: Call = client.get(&route::call(call)).await?;
            let request = SendRequest {
                call,
                name,
                value: Payload {
                    format: Format::Json,
                    data: serde_json::to_vec(&value)?,
                    parts: Vec::new(),
                },
            };
            let () = client
                .post(&route::function_messages(record.function), &request)
                .await?;
        }
        Command::Shell { target, argv } => return shell(client, &target, argv, output).await,
        Command::Rm(args) => {
            let function: Function = client
                .post_empty(&route::function_remove(&args.target))
                .await?;
            output.show(&function, |out| writeln!(out, "{}", function.name))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn shell(
    client: &Client,
    target: &Selector,
    argv: Vec<String>,
    output: Output,
) -> Result<ExitCode> {
    let inspection: Inspection = client.get(&route::function(target)).await?;
    let mut run = inspection.revision.spec.run();
    let request = RequestId::new();
    run.name = Name::create(format!("shell-{request}"))?;
    run.auto_remove = true;
    run.launch.entrypoint = Some("/bin/sh".to_owned());
    run.launch.argv = vec!["-c".to_owned(), IDLE_SCRIPT.to_owned()];
    run.launch.lifetime_ms = Some(MAX_SHELL_MS);
    // A shell looks around; what it writes is no version of a dataset.
    run.launch.datasets.retain(|mount| !mount.writes());
    let instance = instance::create::start(client, run, output).await?;
    let outcome = instance::exec::terminal(client, &instance, argv).await;
    let stopped = instance::change(
        client,
        instance.id,
        instance::Change::Stop,
        RequestId::new(),
        None,
        output,
    )
    .await;
    let outcome = outcome?;
    stopped?;
    Ok(outcome)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let functions: Vec<Summary> = client.get(route::FUNCTIONS).await?;
    let mut table = Table::listing(
        client,
        "NAME\tREVISION\tSTATE\tQUEUED\tRUNNING\tSANDBOXES\tNOTE",
    )
    .await?;
    for Summary { function, counts } in &functions {
        table.project_row(
            function.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                function.name,
                function.revision,
                function.state,
                counts.queued,
                counts.running,
                counts.starting + counts.idle + counts.busy,
                function.blocked.as_deref().unwrap_or("-")
            ),
        );
    }

    output.table(&functions, table)?;
    Ok(())
}

// The arguments as the runner of an SDK reads them.
fn input(arguments: &[String], named: &[String], method: Option<&str>) -> Result<Vec<u8>> {
    let value = |text: &str| -> Result<Value> {
        serde_json::from_str(text).map_err(|error| {
            Error::invalid(format!("{text} is not JSON; quote text as '\"{text}\"'"))
                .with_source(error)
        })
    };
    let args = arguments
        .iter()
        .map(|argument| value(argument))
        .collect::<Result<Vec<_>>>()?;
    let mut kwargs = Map::new();
    for argument in named {
        let (name, text) = parse::pair(argument, "--arg", "NAME=JSON")?;
        kwargs.insert(name.to_owned(), value(text)?);
    }
    Ok(serde_json::to_vec(
        &json!({ "args": args, "kwargs": kwargs, "method": method }),
    )?)
}

async fn finish(
    client: &Client,
    function: FunctionId,
    call: CallId,
    output: Output,
) -> Result<ExitCode> {
    let request = AnswersRequest {
        calls: BTreeSet::from([call]),
        wait_ms: MAX_WAIT_MS,
        ..AnswersRequest::default()
    };
    let answer = loop {
        let mut answers: Vec<Answer> = client
            .post(&route::function_answers(function), &request)
            .await?;
        if let Some(answer) = answers.pop() {
            break answer;
        }
    };
    let outcome = match answer.outcome {
        Some(outcome) => Some(complete(client, function, call, outcome).await?),
        None => None,
    };
    show(outcome, output)
}

// Gets the parts of a large result.
async fn complete(
    client: &Client,
    function: FunctionId,
    call: CallId,
    mut outcome: Outcome<Payload>,
) -> Result<Outcome<Payload>> {
    if let Outcome::Returned { value } | Outcome::Raised { error: value } = &mut outcome {
        for index in 0..value.parts.len() {
            let request = PartRequest { call, index };
            let part: Part = client
                .post(&route::function_result(function), &request)
                .await?;
            value.data.extend(part.data);
        }
    }
    Ok(outcome)
}

fn show(outcome: Option<Outcome<Payload>>, output: Output) -> Result<ExitCode> {
    let Some(outcome) = outcome else {
        return Err(Error::not_found("the result of the call has expired"));
    };
    match outcome {
        Outcome::Returned { value } if value.format == Format::Json => {
            let value: Value = serde_json::from_slice(&value.data)?;
            output.show(&value, |out| match value.as_str() {
                Some(text) => writeln!(out, "{text}"),
                None => writeln!(out, "{value}"),
            })?;
            Ok(ExitCode::SUCCESS)
        }
        Outcome::Returned { .. } if output.json || io::stdout().is_terminal() => {
            Err(Error::unsupported(
                "the call returned a Python object; read it with capsid.Call in Python, or send the pickled bytes to a file",
            ))
        }
        Outcome::Returned { value } => {
            let mut out = output::stdout();
            out.write_all(&value.data)?;
            out.flush()?;
            Ok(ExitCode::SUCCESS)
        }
        Outcome::Raised { error } => {
            let described: Value = serde_json::from_slice(&error.data).unwrap_or_default();
            let field = |name: &str| described.get(name).and_then(Value::as_str);
            if let Some(traceback) = field("traceback") {
                eprint!("{traceback}");
            }
            Err(Error::conflict(format!(
                "the function raised {}: {}",
                field("type").unwrap_or("an error"),
                field("message").unwrap_or("it sent no message")
            )))
        }
        Outcome::TimedOut { timeout_ms } => Err(Error::conflict(format!(
            "the call took longer than {timeout_ms} ms"
        ))),
        Outcome::Failed { reason } => Err(Error::conflict(format!("the call failed: {reason}"))),
        Outcome::Cancelled => Err(Error::conflict("the call was cancelled")),
    }
}

// Prints what the function yields: text as it is, and anything else as JSON.
async fn print_stream(
    client: &Client,
    function: FunctionId,
    call: CallId,
    output: Output,
) -> Result<ExitCode> {
    let path = route::function_stream(function);
    let mut request = StreamRequest {
        call,
        attempt: None,
        offset: 0,
        wait_ms: MAX_WAIT_MS,
    };
    let mut rest = Vec::new();
    let mut out = output::stdout();
    loop {
        let page: StreamPage = client.post(&path, &request).await?;
        request.attempt = page.attempt;
        request.offset = page.offset;
        rest.extend_from_slice(&page.data);
        while let Some(end) = rest.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = rest.drain(..=end).collect();
            let value: Value = serde_json::from_slice(&line)?;
            match value.as_str() {
                Some(text) if !output.json => write!(out, "{text}")?,
                _ => writeln!(out, "{value}")?,
            }
        }

        out.flush()?;
        if let Some(answer) = page.ended {
            return match answer.outcome {
                Some(Outcome::Returned { .. }) => Ok(ExitCode::SUCCESS),
                outcome => show(outcome, output),
            };
        }
    }
}

async fn logs(client: &Client, call: CallId, follow: bool) -> Result<()> {
    // Another attempt at the call writes to another sandbox.
    let mut printed: Option<(AttemptId, u64)> = None;
    let mut shown = CallOutput::new(call);
    loop {
        let record: Call = client.get(&route::call(call)).await?;
        let unfinished = record.state.unfinished();
        if let Some(place) = record.place {
            let offset = match printed {
                Some((attempt, offset)) if attempt == place.attempt => offset,
                _ => place.output_from,
            };
            printed = Some((
                place.attempt,
                print_output(client, place, offset, &mut shown).await?,
            ));
        } else if !follow {
            return match record.state {
                CallState::Queued { .. } => Err(Error::conflict("the call has not started yet")),
                _ => Err(Error::not_found("the call ended before it started")),
            };
        }

        if !follow || !unfinished {
            shown.finish(&mut output::stdout())?;
            return Ok(());
        }

        sleep(FOLLOW_INTERVAL).await;
    }
}

// Prints a call's output from an offset, and returns where it goes on.
async fn print_output(
    client: &Client,
    place: Place,
    mut offset: u64,
    shown: &mut CallOutput,
) -> Result<u64> {
    let Place {
        instance,
        attempt,
        output_to,
        ..
    } = place;
    // The host copies the output a moment after the call ended.
    let wait_ms = output_to.map_or(0, |_| COPY_WAIT_MS);
    let mut out = output::stdout();
    while output_to.is_none_or(|end| offset < end) {
        let page: GuestResult = client
            .get(&format!(
                "{}?offset={offset}&serial=false&attempt={attempt}&wait_ms={wait_ms}",
                route::instance_logs(instance)
            ))
            .await?;
        let GuestResult::Logs {
            next_offset, bytes, ..
        } = page
        else {
            return Err(Error::internal("unexpected log response"));
        };
        if bytes.is_empty() {
            break;
        }

        // Another call of the same sandbox wrote what follows.
        let beyond = output_to.map_or(0, |end| next_offset.saturating_sub(end));
        let kept = len_u64(bytes.len()).saturating_sub(beyond);
        shown.write(&bytes[..to_usize(kept, "output length")?], &mut out)?;
        offset = next_offset;
    }

    out.flush()?;
    Ok(offset)
}
