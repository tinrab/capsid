use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{api::route, bundle::Bundle};
use capsid_protocol::ContentDigest;
use clap::Subcommand;

use crate::output::{Output, Table};

#[derive(Subcommand)]
pub(crate) enum Command {
    Import { directory: PathBuf },

    Ls,

    Rm { bundle: ContentDigest },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Import { directory } => {
            let bundle = client.import_bundle(&directory).await?;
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
