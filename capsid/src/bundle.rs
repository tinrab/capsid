use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    RegistryReference,
    api::route,
    bundle::{Bundle, PullRequest, PushRequest},
    image::PushReceipt,
};
use capsid_protocol::ContentDigest;
use clap::Subcommand;

use crate::output::{Output, Table};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Import a directory's contents into the project as a bundle")]
    Import {
        directory: PathBuf,
    },

    #[command(about = "Push a bundle to a registry as an OCI artifact")]
    Push {
        bundle: ContentDigest,

        reference: RegistryReference,
    },

    #[command(about = "Pull a bundle that capsid bundle push wrote to a registry")]
    Pull {
        reference: RegistryReference,
    },

    Ls,

    Rm {
        bundle: ContentDigest,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Import { directory } => {
            let bundle = client.import_bundle(&directory).await?;
            output.show(&bundle, |out| writeln!(out, "{}", bundle.id))?;
        }
        Command::Push { bundle, reference } => {
            let receipt: PushReceipt = client
                .post(route::BUNDLE_PUSHES, &PushRequest { bundle, reference })
                .await?;
            output.show(&receipt, |out| {
                writeln!(out, "{}@{}", receipt.reference, receipt.manifest)
            })?;
        }
        Command::Pull { reference } => {
            let bundle: Bundle = client
                .post(route::BUNDLE_PULLS, &PullRequest { reference })
                .await?;
            output.show(&bundle, |out| writeln!(out, "{}", bundle.id))?;
        }
        Command::Ls => {
            let bundles: Vec<Bundle> = client.get(route::BUNDLES).await?;
            let mut table = Table::new("BUNDLE\tSIZE_BYTES");
            for bundle in &bundles {
                table.row(format_args!("{}\t{}", bundle.id, bundle.size_bytes));
            }

            output.table(&bundles, table)?;
        }
        Command::Rm { bundle } => {
            let removed: ContentDigest = client.post_empty(&route::bundle_remove(&bundle)).await?;
            output.show(&removed, |out| writeln!(out, "{removed}"))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
