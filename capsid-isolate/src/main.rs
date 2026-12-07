mod catalog;
mod error;
mod executor;
mod invocation;
mod server;

use std::{net::Ipv4Addr, num::NonZeroUsize, process::ExitCode, sync::Arc, thread};

use capsid_model::script::CONTROL_PORT;
use clap::{Parser, Subcommand};
use tokio::net::TcpListener;

use crate::{catalog::Catalog, error::Result, executor::Pool};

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
        #[arg(long, default_value_t = 8080)]
        port: u16,

        // Threads that run isolates; one per CPU by default.
        #[arg(long)]
        executors: Option<NonZeroUsize>,
    },
}

fn main() -> ExitCode {
    let Mode::Serve { port, executors } = Arguments::parse().command;
    match serve(port, executors) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("capsid-isolate: {error}");
            ExitCode::FAILURE
        }
    }
}

// The TLS provider that every HTTP client of the process uses.
fn install_tls() {
    // A second install finds the first in place, which is what it wants.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn serve(port: u16, executors: Option<NonZeroUsize>) -> Result<()> {
    install_tls();
    let executors = executors
        .or_else(|| thread::available_parallelism().ok())
        .map_or(1, NonZeroUsize::get);
    let pool = Pool::start(executors)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async move {
        let catalog = Arc::new(Catalog::create(pool)?);
        let public = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)).await?;
        let control = TcpListener::bind((Ipv4Addr::LOCALHOST, CONTROL_PORT.get())).await?;
        eprintln!("capsid-isolate: serving scripts on port {port} with {executors} executors");
        tokio::spawn(Arc::clone(&catalog).refresh());
        tokio::try_join!(
            server::serve(public, Arc::clone(&catalog), false),
            server::serve(control, catalog, true),
        )?;
        Ok(())
    })
}

#[cfg(test)]
mod testing;

#[cfg(test)]
mod tests;
