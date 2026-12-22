use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Validate as _,
    api::route,
    logs::{SetSinkRequest, Sink, SinkStatus},
};
use clap::Subcommand;

use crate::{cli::parse, output::Output};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Sends the logs of the project, and of those below that have no sink, to an address"
    )]
    Set {
        #[arg(help = "Takes OTLP over HTTP with JSON, such as https://otel.example/v1/logs")]
        url: String,

        #[arg(
            long = "header",
            value_name = "NAME=SECRET",
            help = "A header whose value is a secret of the project; repeat for several"
        )]
        headers: Vec<String>,
    },

    Show,

    Rm,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    let status: SinkStatus = match command {
        Command::Set { url, headers } => {
            let sink = Sink {
                url,
                headers: parse::pairs("--header", "NAME=SECRET", headers, |secret| {
                    Ok(secret.to_owned())
                })?,
            };
            sink.validate()?;
            let request = SetSinkRequest { sink: Some(sink) };
            client.post(route::LOG_SINK, &request).await?
        }
        Command::Show => client.get(route::LOG_SINK).await?,
        Command::Rm => {
            client
                .post(route::LOG_SINK, &SetSinkRequest { sink: None })
                .await?
        }
    };
    output.show(&status, |out| match &status {
        SinkStatus {
            sink: Some(sink), ..
        } => writeln!(out, "logs go to {}", sink.url),
        SinkStatus {
            inherited: true, ..
        } => writeln!(out, "logs go where a project above sends them"),
        _ => writeln!(out, "logs stay in Capsid"),
    })?;
    Ok(ExitCode::SUCCESS)
}
