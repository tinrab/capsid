use std::{
    collections::BTreeSet, io::Write as _, path::PathBuf, process::ExitCode, time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    CallId, FunctionId, Selector,
    api::route,
    function::{
        Answer, AnswersRequest, Call, CallState, CancelRequest, DeployRequest, Format, Function,
        Inspection, MAX_WAIT_MS, NewCall, Outcome, Payload, Place, Spec, SubmitRequest, Submitted,
        Summary,
    },
};
use capsid_protocol::GuestResult;
use clap::Subcommand;
use serde_json::{Map, Value, json};

use crate::{
    cli::{PlacementArgs, TargetArgs, parse},
    definition::read_definition,
    output::{self, Output, Table},
};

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

    #[command(about = "Call a function with JSON arguments and print what it returns")]
    Call {
        target: Selector,

        #[arg(help = "Positional arguments in JSON, such as 3, '\"text\"', or '[1, 2]'")]
        arguments: Vec<String>,

        #[arg(long = "arg", value_name = "NAME=JSON", help = "An argument by name")]
        named: Vec<String>,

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
    },

    #[command(about = "Stop a call")]
    Cancel {
        call: CallId,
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
        Command::Call {
            target,
            arguments,
            named,
            detach,
            keep,
        } => {
            let input = Payload {
                format: Format::Json,
                data: input(&arguments, &named)?,
            };
            let id = CallId::new();
            let request = SubmitRequest {
                calls: vec![NewCall { id, input }],
                keep_ms: keep.map(millis),
            };
            let submitted: Submitted = client
                .post(&route::function_calls(&target), &request)
                .await?;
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
        Command::Logs { call } => logs(client, call).await?,
        Command::Cancel { call } => {
            let record: Call = client.get(&route::call(call)).await?;
            let request = CancelRequest {
                calls: BTreeSet::from([call]),
            };
            let () = client
                .post(&route::function_cancel(record.function), &request)
                .await?;
        }
        Command::Rm(args) => {
            let function: Function = client
                .post_empty(&route::function_remove(&args.target))
                .await?;
            output.show(&function, |out| writeln!(out, "{}", function.name))?;
        }
    }
    Ok(ExitCode::SUCCESS)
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
fn input(arguments: &[String], named: &[String]) -> Result<Vec<u8>> {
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
        &json!({ "args": args, "kwargs": kwargs }),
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
    let Some(outcome) = answer.outcome else {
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

async fn logs(client: &Client, call: CallId) -> Result<()> {
    let record: Call = client.get(&route::call(call)).await?;
    let Some(place) = record.place else {
        return match record.state {
            CallState::Queued { .. } => Err(Error::conflict("the call has not started yet")),
            _ => Err(Error::not_found("the call ended before it started")),
        };
    };
    let Place {
        instance,
        attempt,
        output_from,
        output_to,
    } = place;
    let mut offset = output_from;
    let mut out = output::stdout();
    while output_to.is_none_or(|end| offset < end) {
        let page: GuestResult = client
            .get(&format!(
                "{}?offset={offset}&serial=false&attempt={attempt}&wait_ms=0",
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
        let kept = bytes
            .len()
            .saturating_sub(usize::try_from(beyond).unwrap_or_default());
        out.write_all(&bytes[..kept])?;
        offset = next_offset;
    }
    out.flush()?;
    Ok(())
}
