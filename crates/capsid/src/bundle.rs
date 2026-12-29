use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    RegistryReference,
    api::route,
    bundle::{Bundle, PullRequest, PushRequest},
    image::version::PushReceipt,
};
use capsid_protocol::ContentDigest;
use clap::Subcommand;

use crate::{
    image,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Import a directory's contents into the project as a bundle")]
    Import { directory: PathBuf },

    #[command(about = "Push a bundle to a registry as an OCI artifact")]
    Push {
        bundle: ContentDigest,

        reference: RegistryReference,
    },

    #[command(about = "Pull a bundle that `capsid bundle push` wrote to a registry")]
    Pull { reference: RegistryReference },

    #[command(about = "List the bundles")]
    Ls,

    #[command(about = "Remove a bundle")]
    Rm { bundle: ContentDigest },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Import { directory } => {
            let bundle = client.import_bundle(&directory).await?;
            output.line(&bundle, &bundle.id)?;
        }
        Command::Push { bundle, reference } => {
            let receipt: PushReceipt = client
                .post(route::BUNDLE_PUSHES, &PushRequest { bundle, reference })
                .await?;
            image::show_receipt(&receipt, output)?;
        }
        Command::Pull { reference } => {
            let bundle: Bundle = client
                .post(route::BUNDLE_PULLS, &PullRequest { reference })
                .await?;
            output.line(&bundle, &bundle.id)?;
        }
        Command::Ls => {
            let bundles: Vec<Bundle> = client.get(route::BUNDLES).await?;
            let mut table = Table::new("ID\tBYTES");
            for bundle in &bundles {
                table.row(format_args!("{}\t{}", bundle.id, bundle.size_bytes));
            }

            output.table(&bundles, table)?;
        }
        Command::Rm { bundle } => {
            let removed: Bundle = client.post_empty(&route::bundle_remove(&bundle)).await?;
            output.line(&removed, &removed.id)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
