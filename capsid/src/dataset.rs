use std::{
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
    process::ExitCode,
};

use capsid_client::Client;
use capsid_dataset::scan;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, Selector,
    api::route,
    dataset::{
        CHUNK_BYTES, CreateRequest, Dataset, Inspection, Missing, PublishRequest, RemoveRequest,
        ShareRequest, Version,
    },
};
use clap::{Subcommand, ValueEnum};
use tokio::task;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{Output, Table},
};

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Audience {
    #[value(help = "The projects below")]
    Subtree,

    #[value(help = "Only its own project again")]
    None,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a dataset without any version")]
    Create {
        name: Name,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Publish a directory as the next version; a broken upload goes on")]
    Put {
        dataset: Selector,

        directory: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    #[command(about = "Show a dataset with its versions")]
    Inspect(TargetArgs),

    #[command(about = "Let the projects below read a dataset, or no longer")]
    Share {
        dataset: Selector,

        #[arg(long, value_enum)]
        with: Audience,
    },

    #[command(about = "Remove a dataset, or one version of it")]
    Rm {
        dataset: Selector,

        #[arg(long)]
        version: Option<u32>,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create { name, request } => {
            let request = CreateRequest {
                request_id: request.announce("dataset creation", output),
                name,
            };
            let dataset: Dataset = client.post(route::DATASETS, &request).await?;
            output.show(&dataset, |out| writeln!(out, "{}", dataset.name))?;
        }
        Command::Put {
            dataset,
            directory,
            request,
        } => put(client, &dataset, directory, request, output).await?,
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let found: Inspection = client.get(&route::dataset(&args.target)).await?;
            output.describe(&found)?;
        }
        Command::Share { dataset, with } => {
            let request = ShareRequest {
                shared: with == Audience::Subtree,
            };
            let path = route::dataset_share(&dataset);
            let dataset: Dataset = client.post(&path, &request).await?;
            output.show(&dataset, |out| writeln!(out, "{}", dataset.name))?;
        }
        Command::Rm { dataset, version } => {
            let path = route::dataset_remove(&dataset);
            let dataset: Dataset = client.post(&path, &RemoveRequest { version }).await?;
            output.show(&dataset, |out| writeln!(out, "{}", dataset.name))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let datasets: Vec<Dataset> = client.get(route::DATASETS).await?;
    let mut table = Table::listing(client, "NAME\tNEWEST\tSHARED\tDATASET").await?;
    for dataset in &datasets {
        table.project_row(
            dataset.project,
            format_args!(
                "{}\t{}\t{}\t{}",
                dataset.name,
                dataset.newest,
                if dataset.shared { "subtree" } else { "-" },
                dataset.id
            ),
        );
    }

    output.table(&datasets, table)?;
    Ok(())
}

// Sends only the files that the controller lacks, each from where an earlier
// upload stopped.
async fn put(
    client: &Client,
    dataset: &Selector,
    directory: PathBuf,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let scanned = task::spawn_blocking(move || scan(&directory, u64::MAX)).await??;
    let missing: Vec<Missing> = client
        .post(&route::dataset_missing(dataset), &scanned.manifest)
        .await?;
    for mut file in missing {
        let path = scanned
            .sources
            .get(&file.digest)
            .ok_or_else(|| Error::internal("the controller asks for an unknown file"))?;
        let mut source = File::open(path)?;
        // An empty file still needs its one piece.
        loop {
            source.seek(SeekFrom::Start(file.offset))?;
            let mut piece = Vec::new();
            Read::by_ref(&mut source)
                .take(CHUNK_BYTES)
                .read_to_end(&mut piece)?;
            if piece.is_empty() && file.offset < file.bytes {
                return Err(Error::conflict(format!(
                    "{} changed while it was sent",
                    path.display()
                )));
            }

            let target = format!(
                "{}?digest={}&bytes={}&offset={}",
                route::dataset_files(dataset),
                file.digest,
                file.bytes,
                file.offset
            );
            file.offset = client.put_bytes(&target, piece).await?;
            if file.offset >= file.bytes {
                break;
            }
        }
    }

    let request = PublishRequest {
        request_id: request.announce("dataset version", output),
        manifest: scanned.manifest,
    };
    let version: Version = client
        .post(&route::dataset_versions(dataset), &request)
        .await?;
    output.show(&version, |out| {
        writeln!(out, "{dataset}:{}", version.number)
    })?;
    Ok(())
}
