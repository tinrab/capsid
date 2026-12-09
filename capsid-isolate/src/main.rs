mod catalog;
mod conversion;
mod error;
mod executor;
mod invocation;
mod meters;
mod server;

use std::{net::Ipv4Addr, num::NonZeroUsize, process::ExitCode, sync::Arc, thread};

use capsid_core::{ErrorReport, diagnostic};
use capsid_model::script::CONTROL_PORT;
use clap::{Parser, Subcommand};
use rustls::crypto::ring;
use tokio::{net::TcpListener, runtime};

use crate::{
    catalog::Catalog,
    error::Result,
    executor::{Heap, Pool, host_budget_mib},
    server::Port,
};

const DEFAULT_PORT: u16 = 8080;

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
    },
}

fn main() -> ExitCode {
    let Mode::Serve {
        port,
        executors,
        heap_mib,
    } = Arguments::parse().command;
    match serve(port, executors, heap_mib) {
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

fn serve(port: u16, executors: Option<NonZeroUsize>, heap_mib: Option<u64>) -> Result<()> {
    install_tls();
    let executors = executors
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    let heap_mib = match heap_mib {
        Some(heap_mib) => heap_mib,
        None => host_budget_mib()?,
    };
    let pool = Pool::start(executors, Heap::new(heap_mib))?;
    let runtime = runtime::Builder::new_multi_thread()
        .worker_threads(SERVER_THREADS)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let catalog = Arc::new(Catalog::create(pool)?);
        let published = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await?;
        let control = TcpListener::bind((Ipv4Addr::LOCALHOST, CONTROL_PORT.get())).await?;
        diagnostic::info!(
            "capsid-isolate: serving scripts on port {port} with {executors} executors and {heap_mib} MiB of isolate heap"
        );
        tokio::spawn(Arc::clone(&catalog).refresh());
        tokio::spawn(Arc::clone(&catalog).report());
        tokio::try_join!(
            server::serve(published, Arc::clone(&catalog), Port::Published),
            server::serve(control, catalog, Port::Control),
        )?;
        Ok(())
    })
}

#[cfg(test)]
mod tests;
