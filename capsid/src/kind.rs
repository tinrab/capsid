use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Name, Validate,
    api::route,
    kind::{
        ApplyObjectRequest, CustomObject, Kind, KindFile, KindName, ObjectFile, PutKindRequest,
        RemoveObjectRequest,
    },
};
use clap::Subcommand;

use crate::{
    cli::RequestArgs,
    definition::read_toml,
    output::{Output, Table, joined, or_dash, span},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Declare a kind, or change it, from a TOML file with its name, the script that reconciles its objects, and the JSON Schema of their specs; this project and the projects below it may then create objects of it"
    )]
    Deploy { file: PathBuf },

    #[command(
        about = "List the kinds this project may use: its own and those of the projects above"
    )]
    Ls,

    #[command(about = "Show a kind")]
    Inspect { name: KindName },

    #[command(about = "Remove a kind of this project, once it has no objects")]
    Rm { name: KindName },
}

#[derive(Subcommand)]
pub(crate) enum ObjectCommand {
    #[command(
        about = "Create an object of a kind, or change its spec, from a TOML file with its kind, its name, and its spec"
    )]
    Put {
        file: PathBuf,

        #[arg(long, help = "Refuse the change if the object is at another revision")]
        if_revision: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the objects of a kind")]
    Ls { kind: KindName },

    #[command(about = "Show an object")]
    Inspect { kind: KindName, name: Name },

    #[command(
        about = "Remove an object; Capsid removes it once the kind's reconciler has released it, or at once with --force"
    )]
    Rm {
        kind: KindName,

        name: Name,

        #[arg(
            long,
            help = "Drop what holds the removal, for an object whose reconciler is gone; takes kind.write on the kind's own project"
        )]
        force: bool,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy { file } => {
            let file: KindFile = read_toml(&file)?;
            file.spec.validate()?;
            let request = PutKindRequest { spec: file.spec };
            let kind: Kind = client.post(&route::kind(&file.name), &request).await?;
            output.line(&kind, &kind.name)?;
        }
        Command::Ls => {
            let kinds: Vec<Kind> = client.get(route::KINDS).await?;
            let mut table = Table::listing(client, "NAME\tRECONCILER\tRESYNC").await?;
            for kind in &kinds {
                let reconciler = kind.spec.reconciler().ok();
                table.project_row(
                    kind.project,
                    format_args!(
                        "{}\t{}\t{}",
                        kind.name,
                        or_dash(reconciler),
                        span(kind.spec.resync_every_ms())
                    ),
                );
            }

            output.table(&kinds, table)?;
        }
        Command::Inspect { name } => {
            let kind: Kind = client.get(&route::kind(&name)).await?;
            output.describe(&kind)?;
        }
        Command::Rm { name } => {
            let kind: Kind = client.post_empty(&route::kind_remove(&name)).await?;
            output.line(&kind, &kind.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn run_object(
    command: ObjectCommand,
    client: &Client,
    output: Output,
) -> Result<ExitCode> {
    match command {
        ObjectCommand::Put {
            file,
            if_revision,
            request,
        } => {
            let file: ObjectFile = read_toml(&file)?;
            let request = ApplyObjectRequest {
                request_id: request.announce("object change", output),
                spec: file.spec,
                if_revision,
            };
            request.validate()?;
            let object: CustomObject = client
                .post(&route::kind_object(&file.kind, &file.name), &request)
                .await?;
            output.line(&object, &object.name)?;
        }
        ObjectCommand::Ls { kind } => {
            let objects: Vec<CustomObject> = client.get(&route::kind_objects(&kind)).await?;
            let mut table =
                Table::listing(client, "NAME\tSTATE\tGENERATION\tREVISION\tFINALIZERS").await?;
            for object in &objects {
                table.project_row(
                    object.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        object.name,
                        object.state(),
                        object.generation,
                        object.revision,
                        joined(&object.finalizers),
                    ),
                );
            }

            output.table(&objects, table)?;
        }
        ObjectCommand::Inspect { kind, name } => {
            let object: CustomObject = client.get(&route::kind_object(&kind, &name)).await?;
            output.describe(&object)?;
        }
        ObjectCommand::Rm { kind, name, force } => {
            let object: CustomObject = client
                .post(
                    &route::kind_object_remove(&kind, &name),
                    &RemoveObjectRequest { force },
                )
                .await?;
            output.line(&object, &object.name)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
