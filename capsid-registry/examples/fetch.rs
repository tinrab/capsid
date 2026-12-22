use std::{
    collections::HashSet,
    error,
    fs::{self, File},
    path::PathBuf,
    time::Duration,
};

use capsid_model::RegistryReference;
use capsid_registry::{RegistryClient, RegistryOptions, ResolvedImage};
use clap::Parser;

const MAX_PLAN_BYTES: u64 = 40 * 1024 * 1024;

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
async fn main() -> Result<(), Box<dyn error::Error>> {
    let args = Args::parse();
    let mut roots = Vec::new();
    for path in args.ca {
        roots.push(fs::read(path)?);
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
        let bytes = capsid_protocol::read_bounded(File::open(path)?, MAX_PLAN_BYTES)?;
        serde_json::from_slice::<ResolvedImage>(&bytes)?
    } else {
        session.resolve().await?
    };
    if image.reference() != &requested {
        return Err("saved resolution belongs to a different reference".into());
    }

    if let Some(path) = args.plan_out {
        fs::write(path, serde_json::to_vec(&image)?)?;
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
