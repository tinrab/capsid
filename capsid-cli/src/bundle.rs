use std::{io::Write, path::PathBuf, process::ExitCode};

use capsid::error::Result;
use capsid_client::Client;
use capsid_model::{api::route, bundle::Bundle};
use capsid_protocol::ContentDigest;
use clap::Subcommand;

use crate::output;

#[derive(Subcommand)]
pub(crate) enum Command {
    Push { directory: PathBuf },

    Ls,

    Rm { bundle: ContentDigest },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Push { directory } => {
            let bundle = client.push_bundle(&directory).await?;
            output::show(json, &bundle, |out| writeln!(out, "{}", bundle.id))?;
        }
        Command::Ls => {
            let bundles: Vec<Bundle> = client.get(route::BUNDLES).await?;
            output::show(json, &bundles, |out| {
                writeln!(out, "BUNDLE\tSIZE_BYTES")?;
                for bundle in &bundles {
                    writeln!(out, "{}\t{}", bundle.id, bundle.size_bytes)?;
                }
                Ok(())
            })?;
        }
        Command::Rm { bundle } => {
            let removed: ContentDigest = client.post(&route::bundle_remove(&bundle), &()).await?;
            output::show(json, &removed, |out| writeln!(out, "{removed}"))?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
