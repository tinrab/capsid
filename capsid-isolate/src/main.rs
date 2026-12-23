mod alarms;
mod body;
mod catalog;
mod connection;
mod conversion;
mod error;
mod executor;
mod guest;
mod invocation;
mod meters;
mod server;
mod sockets;
mod storage;

use std::{
    net::Ipv4Addr, num::NonZeroUsize, path::PathBuf, process::ExitCode, sync::Arc, thread,
    time::Duration,
};

use capsid_core::{ErrorReport, diagnostic};
use capsid_model::script::CONTROL_PORT;
use capsid_protocol::guest::LOOPBACK;
use clap::{Parser, Subcommand};
use rustls::crypto::ring;
use tokio::{
    net::TcpListener,
    runtime::{self, Handle},
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    time,
};

use crate::{
    catalog::Catalog,
    error::Result,
    executor::{Durables, Heap, Pool, host_budget_mib},
    guest::{Api, Guest},
    sockets::Sockets,
};

const DEFAULT_DATA_DIR: &str = "/var/lib/capsid-isolate";

// Tokio threads for the listeners and the guest API; scripts run on the
// executor threads.
const SERVER_THREADS: usize = 2;

// How long a stopping host gives its sockets to send their close frames.
const CLOSE_GRACE: Duration = Duration::from_secs(1);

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
    #[command(about = "Serve the project's scripts on the control port")]
    Serve {
        #[arg(long, help = "Threads that run isolates; one per CPU by default")]
        executors: Option<NonZeroUsize>,

        #[arg(
            long,
            help = "Memory in MiB that the isolates' heaps share; three quarters of the host's by default"
        )]
        heap_mib: Option<u64>,

        #[arg(
            long,
            default_value = DEFAULT_DATA_DIR,
            help = "Where copies of the databases of durables live, which the worker keeps"
        )]
        data_dir: PathBuf,
    },
}

fn main() -> ExitCode {
    let Mode::Serve {
        executors,
        heap_mib,
        data_dir,
    } = Arguments::parse().command;
    match serve(executors, heap_mib, data_dir) {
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

fn serve(executors: Option<NonZeroUsize>, heap_mib: Option<u64>, data_dir: PathBuf) -> Result<()> {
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
        let api = Api::new(LOOPBACK.into());
        let guest = Arc::new(Guest::create(api.clone(), Handle::current())?);
        let (calls, receiver) = mpsc::unbounded_channel();
        let (alarms, notes) = mpsc::unbounded_channel();
        let sockets = Arc::new(Sockets::default());
        let pool = Pool::start(
            executors,
            Heap::new(heap_mib),
            Durables {
                root: data_dir,
                committer: Arc::clone(&guest) as _,
                calls,
                sockets: Arc::clone(&sockets),
                alarms: alarms.clone(),
                api,
            },
        )?;
        let catalog = Arc::new(Catalog::create(pool, guest, sockets, alarms));
        let mut terminated = signal(SignalKind::terminate())?;
        // The agent forwards connections from Capsid to the guest's loopback.
        let control = TcpListener::bind((Ipv4Addr::LOCALHOST, CONTROL_PORT.get())).await?;
        diagnostic::info!(
            "capsid-isolate: serving scripts on port {CONTROL_PORT} with {executors} executors and {heap_mib} MiB of isolate heap"
        );
        tokio::spawn(Arc::clone(&catalog).refresh());
        tokio::spawn(Arc::clone(&catalog).report());
        tokio::spawn(Arc::clone(&catalog).calls(receiver));
        tokio::spawn(Arc::clone(&catalog).run_alarms(notes));
        tokio::spawn(server::serve(control, Arc::clone(&catalog)));
        terminated.recv().await;
        // Clients learn the host is going, so they connect again to the
        // durable's next host.
        catalog.stop();
        time::sleep(CLOSE_GRACE).await;
        Ok(())
    })
}

#[cfg(test)]
mod tests;
