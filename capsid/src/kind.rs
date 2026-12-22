use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    Name, RequestId, Validate,
    api::route,
    kind::{
        ApplyObjectRequest, CustomObject, Kind, KindFile, KindName, ObjectFile, PutKindRequest,
        RemoveObjectRequest,
    },
};
use clap::Subcommand;

use crate::{
    definition::MAX_DEFINITION_BYTES,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Declares a kind, or changes it, from a TOML file with its name, the script that reconciles its objects, and the JSON Schema of their specs; this project and the projects below it may then create objects of it"
    )]
    Deploy {
        file: PathBuf,
    },

    #[command(
        about = "Lists the kinds this project may use: its own and those of the projects above"
    )]
    Ls,

    Get {
        name: KindName,
    },

    #[command(about = "Removes a kind of this project, once it has no objects")]
    Rm {
        name: KindName,
    },
}

#[derive(Subcommand)]
pub(crate) enum ObjectCommand {
    #[command(
        about = "Creates an object of a kind, or changes its spec, from a TOML file with its kind, its name, and its spec"
    )]
    Apply {
        file: PathBuf,

        #[arg(long, help = "Refuses the change if the object is at another revision")]
        if_revision: Option<u64>,
    },

    Ls {
        kind: KindName,
    },

    Get {
        kind: KindName,

        name: Name,
    },

    #[command(
        about = "Removes an object; it goes once the kind's script lets it go, or at once with --force"
    )]
    Rm {
        kind: KindName,

        name: Name,

        #[arg(
            long,
            help = "Drops what holds the removal, for an object whose script is gone; takes kind.write on the kind's own project"
        )]
        force: bool,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Deploy { file } => {
            let file: KindFile = capsid_host::read_toml(&file, MAX_DEFINITION_BYTES)?;
            file.spec.validate()?;
            let request = PutKindRequest { spec: file.spec };
            let kind: Kind = client.post(&route::kind(&file.name), &request).await?;
            output.describe(&kind)?;
        }
        Command::Ls => {
            let kinds: Vec<Kind> = client.get(route::KINDS).await?;
            let mut table = Table::listing(client, "NAME\tRECONCILER\tRESYNC MS").await?;
            for kind in &kinds {
                let reconciler = kind
                    .spec
                    .reconciler()
                    .map_or_else(|_| "-".to_owned(), |reconciler| reconciler.to_string());
                table.project_row(
                    kind.project,
                    format_args!(
                        "{}\t{reconciler}\t{}",
                        kind.name,
                        kind.spec.resync_every_ms()
                    ),
                );
            }

            output.table(&kinds, table)?;
        }
        Command::Get { name } => {
            let kind: Kind = client.get(&route::kind(&name)).await?;
            output.describe(&kind)?;
        }
        Command::Rm { name } => {
            let kind: Kind = client.post_empty(&route::kind_remove(&name)).await?;
            output.describe(&kind)?;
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
        ObjectCommand::Apply { file, if_revision } => {
            let file: ObjectFile = capsid_host::read_toml(&file, MAX_DEFINITION_BYTES)?;
            let request = ApplyObjectRequest {
                request_id: RequestId::new(),
                spec: file.spec,
                if_revision,
            };
            request.validate()?;
            let object: CustomObject = client
                .post(&route::kind_object(&file.kind, &file.name), &request)
                .await?;
            output.describe(&object)?;
        }
        ObjectCommand::Ls { kind } => {
            let objects: Vec<CustomObject> = client.get(&route::kind_objects(&kind)).await?;
            let mut table =
                Table::listing(client, "NAME\tSTATE\tGENERATION\tREVISION\tFINALIZERS").await?;
            for object in &objects {
                let finalizers: Vec<&str> = object.finalizers.iter().map(Name::as_str).collect();
                table.project_row(
                    object.project,
                    format_args!(
                        "{}\t{}\t{}\t{}\t{}",
                        object.name,
                        object.state(),
                        object.generation,
                        object.revision,
                        if finalizers.is_empty() {
                            "-".to_owned()
                        } else {
                            finalizers.join(",")
                        }
                    ),
                );
            }

            output.table(&objects, table)?;
        }
        ObjectCommand::Get { kind, name } => {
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
            output.describe(&object)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
