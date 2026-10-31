//! Development driver for registry acquisition, independent of the Cell daemon.

use cell_registry::{RegistryClient, RegistryOptions, RegistryReference, ResolvedImage};
use clap::Parser;
use std::{collections::HashSet, io::Read, path::PathBuf, process::ExitCode, time::Duration};

#[derive(Parser)]
struct Args {
    reference: RegistryReference,
    #[arg(long)]
    layout: Option<PathBuf>,
    #[arg(long)]
    plan_in: Option<PathBuf>,
    #[arg(long)]
    plan_out: Option<PathBuf>,
    #[arg(long)]
    insecure_registry: Vec<String>,
    #[arg(long)]
    ca: Vec<PathBuf>,
    #[arg(long, default_value_t = 180_000)]
    deadline_ms: u64,
    #[arg(long, default_value_t = 60_000)]
    request_ms: u64,
    #[arg(long, default_value_t = 10_000)]
    idle_ms: u64,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("registry-fetch: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let mut roots = Vec::new();
    for path in args.ca {
        roots.push(std::fs::read(path)?);
    }
    let client = RegistryClient::create(RegistryOptions {
        insecure_registries: HashSet::from_iter(args.insecure_registry),
        root_certificates: roots,
        deadline: Duration::from_millis(args.deadline_ms),
        request_timeout: Duration::from_millis(args.request_ms),
        idle_timeout: Duration::from_millis(args.idle_ms),
        ..Default::default()
    })?;
    let requested = args.reference;
    let mut session = client.session(requested.clone(), None)?;
    let image = if let Some(path) = args.plan_in {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(40 * 1024 * 1024 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 40 * 1024 * 1024 {
            return Err("resolution file exceeds 40 MiB".into());
        }
        serde_json::from_slice::<ResolvedImage>(&bytes)?
    } else {
        session.resolve().await?
    };
    if image.reference() != &requested {
        return Err("saved resolution belongs to a different reference".into());
    }
    if let Some(path) = args.plan_out {
        std::fs::write(path, serde_json::to_vec(&image)?)?;
    }
    if let Some(path) = args.layout {
        session.fetch_layout(&image, &path).await?;
    }
    println!(
        "{}",
        serde_json::to_string(
            &serde_json::json!({"reference":image.reference(),"root":image.root(),"manifest":image.manifest(),"metadata_objects":image.metadata().len(),"layers":image.layers()?.len()})
        )?
    );
    Ok(())
}
