mod catalog;
mod conversion;
mod error;
mod executor;
mod guest;
mod invocation;
mod meters;
mod server;
mod storage;

use std::{net::Ipv4Addr, num::NonZeroUsize, path::PathBuf, process::ExitCode, sync::Arc, thread};

use capsid_core::{ErrorReport, diagnostic};
use capsid_model::script::CONTROL_PORT;
use clap::{Parser, Subcommand};
use rustls::crypto::ring;
use tokio::{
    net::TcpListener,
    runtime::{self, Handle},
    sync::mpsc,
};

use crate::{
    catalog::Catalog,
    error::Result,
    executor::{Durables, Heap, Pool, host_budget_mib},
    guest::Guest,
    server::Port,
};

const DEFAULT_PORT: u16 = 8080;

const DEFAULT_DATA_DIR: &str = "/var/lib/capsid-isolate";

// Tokio threads for the listeners and the guest API; scripts run on the
// executor threads.
const SERVER_THREADS: usize = 2;

#[derive(Parser)]
#[command(
    name = "capsid-isolate",
    about = "Runs a project's scripts in V8 isolates"
)]
struct Arguments {
    #[command(subcommand)]
    command: Mode,
}

#[derive(Subcommand)]
enum Mode {
    // Serves the project's scripts on the published port and the control port.
    Serve {
        #[arg(long, default_value_t = DEFAULT_PORT)]
        port: u16,

        // Threads that run isolates; one per CPU by default.
        #[arg(long)]
        executors: Option<NonZeroUsize>,

        // The memory every isolate heap shares; three quarters of the
        // host's memory by default.
        #[arg(long)]
        heap_mib: Option<u64>,

        // Where the databases of durables live; a cache of what the worker
        // keeps.
        #[arg(long, default_value = DEFAULT_DATA_DIR)]
        data_dir: PathBuf,
    },
}

fn main() -> ExitCode {
    let Mode::Serve {
        port,
        executors,
        heap_mib,
        data_dir,
    } = Arguments::parse().command;
    match serve(port, executors, heap_mib, data_dir) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("capsid-isolate: {}", error.report());
            ExitCode::FAILURE
        }
    }
}

// The TLS provider that every HTTP client of the process uses.
fn install_tls() {
    // A second install finds the first in place, which is what it wants.
    let _ = ring::default_provider().install_default();
}

fn serve(
    port: u16,
    executors: Option<NonZeroUsize>,
    heap_mib: Option<u64>,
    data_dir: PathBuf,
) -> Result<()> {
    install_tls();
    let executors = executors
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    let heap_mib = match heap_mib {
        Some(heap_mib) => heap_mib,
        None => host_budget_mib()?,
    };
    let runtime = runtime::Builder::new_multi_thread()
        .worker_threads(SERVER_THREADS)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let guest = Arc::new(Guest::create(Handle::current())?);
        let (calls, receiver) = mpsc::unbounded_channel();
        let pool = Pool::start(
            executors,
            Heap::new(heap_mib),
            Durables {
                root: data_dir,
                committer: Arc::clone(&guest) as _,
                calls,
            },
        )?;
        let catalog = Arc::new(Catalog::create(pool, guest));
        let published = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await?;
        let control = TcpListener::bind((Ipv4Addr::LOCALHOST, CONTROL_PORT.get())).await?;
        diagnostic::info!(
            "capsid-isolate: serving scripts on port {port} with {executors} executors and {heap_mib} MiB of isolate heap"
        );
        tokio::spawn(Arc::clone(&catalog).refresh());
        tokio::spawn(Arc::clone(&catalog).report());
        tokio::spawn(Arc::clone(&catalog).calls(receiver));
        tokio::try_join!(
            server::serve(published, Arc::clone(&catalog), Port::Published),
            server::serve(control, catalog, Port::Control),
        )?;
        Ok(())
    })
}

#[cfg(test)]
mod tests;
