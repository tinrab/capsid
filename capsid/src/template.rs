use std::{
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Category, IdempotentRequest,
    api::{ShareRequest, route},
    project::Share,
    template::{CreateRequest, Inspection, State},
};
use capsid_protocol::ErrorReport;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
    project::{self, ProjectNames},
    wait,
};

const TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: Option<String>,

        #[arg(long = "from")]
        instance: String,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(short = 'd', long)]
        detach: bool,
    },

    Ls,

    Inspect(TargetArgs),

    // Shares a template of the selected project with the projects below it,
    // or with every project, which takes a cluster admin; `private` stops
    // sharing.
    Share {
        target: String,

        #[arg(long, default_value = "subtree")]
        with: Share,
    },

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            instance,
            request,
            detach,
        } => {
            let request = CreateRequest {
                request_id: request.announce("template", json),
                instance,
                name,
            };
            let inspection = if detach {
                client.post(route::TEMPLATES, &request).await?
            } else {
                capture(client, &request, json).await?
            };
            show(&inspection, json)?;
            if let State::Failed { reason } = inspection.record.state {
                return Err(Error::internal(reason));
            }
        }
        Command::Ls => {
            let values: Vec<Inspection> = client.get(route::TEMPLATES).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &values, |out| {
                for value in &values {
                    write!(
                        out,
                        "{}",
                        ProjectNames::cell(projects, value.record.project)
                    )?;
                    describe(out, value)?;
                }
                Ok(())
            })?;
        }
        Command::Inspect(args) => {
            let value: Inspection = client
                .get(&route::template(route::selector(&args.target)?))
                .await?;
            output::describe(json, &value)?;
        }
        Command::Share { target, with } => {
            let request = ShareRequest {
                name: None,
                share: with,
            };
            let path = route::template_share(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            show(&inspection, json)?;
        }
        Command::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("template removal", json),
            };
            let path = route::template_remove(route::selector(&target)?);
            let inspection: Inspection = client.post(&path, &request).await?;
            show(&inspection, json)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// The source instance may be busy with another capture; the request is
// retried until the daemon accepts it, then followed until it settles.
async fn capture(client: &Client, request: &CreateRequest, json: bool) -> Result<Inspection> {
    let mut reported = json;
    let mut accepted: Option<Inspection> = None;
    wait::until(
        TIMEOUT,
        async || {
            let inspection: Inspection = match &accepted {
                Some(inspection) => client.get(&route::template(inspection.record.id)).await?,
                None => match client.post(route::TEMPLATES, request).await {
                    Ok(inspection) => inspection,
                    Err(error) if error.category() == Category::Busy => {
                        if !reported {
                            eprintln!("waiting to capture template: {}", error.report());
                            reported = true;
                        }
                        return Ok(None);
                    }
                    Err(error) => return Err(error.into()),
                },
            };
            if inspection.record.state == State::Creating {
                accepted = Some(inspection);
                return Ok(None);
            }
            Ok(Some(inspection))
        },
        || {
            format!(
                "template capture remains pending; inspect it or retry request {}",
                request.request_id
            )
        },
    )
    .await
}

fn show(value: &Inspection, json: bool) -> Result<()> {
    output::show(json, value, |out| describe(out, value))?;
    Ok(())
}

fn describe(out: &mut impl Write, value: &Inspection) -> io::Result<()> {
    writeln!(
        out,
        "{}\t{}\t{}\t{} bytes\t{} consumers{}",
        value.record.id,
        value.record.name.as_deref().unwrap_or("-"),
        match value.record.state {
            State::Creating => "creating",
            State::Ready => "ready",
            State::Failed { .. } => "failed",
            State::Deleting => "deleting",
            State::Deleted => "deleted",
        },
        value.record.reserved_bytes,
        value.consumers.len()
            + value.workload_consumers.len()
            + value.pool_consumers.len()
            + value.durable_consumers.len(),
        value
            .record
            .blocked
            .as_ref()
            .map_or(String::new(), |reason| format!("\t{reason}"))
    )
}
