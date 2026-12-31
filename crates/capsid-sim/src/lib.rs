mod lifecycle;
mod links;
mod sandbox;
mod setup;
mod worker;

use std::{
    fs, future,
    num::{NonZeroU8, NonZeroU16},
    os::unix::net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use capsid_api::Mcp;
use capsid_authority::Authority;
use capsid_cluster::Service;
use capsid_core::{Category, files};
use capsid_daemon::{
    daemon::{self, Beside, Config},
    host::RuntimeOptions,
};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, secret::SealingKey};
use capsid_model::{AttemptId, Name};
use tokio::{sync::oneshot, task::JoinSet, time};
use tokio_util::sync::CancellationToken;

use crate::{links::Links, worker::Worker};

const RETRY_INTERVAL: Duration = Duration::from_millis(20);

// A cluster to simulate, with one service whose replicas are sockets.
pub struct Options {
    // Where the state and the sockets go, which has to be empty.
    pub directory: PathBuf,

    pub workers: NonZeroU8,

    pub name: Name,

    pub replicas: NonZeroU16,

    // Ledgers that every replica may append to.
    pub ledgers: Vec<Name>,

    // How long a replica that is to stop may take to hand over.
    pub handover_ms: u64,
}

impl Options {
    // Where operators reach the cluster.
    pub fn api(&self) -> PathBuf {
        self.directory.join("api.sock")
    }

    fn controller(&self) -> StateRoot {
        StateRoot::new(self.directory.join("controller"))
    }

    // The guest API of each replica, in the order of their numbers.
    pub fn sockets(&self) -> Vec<PathBuf> {
        (0..self.replicas.get())
            .map(|ordinal| self.directory.join(format!("{}-{ordinal}.sock", self.name)))
            .collect()
    }

    // The path of a socket has little room, which a deep directory takes up.
    fn check_paths(&self) -> Result<()> {
        let last = format!("{}-{}", self.name, self.replicas);
        let sockets = [
            self.controller().cluster().socket(),
            sandbox::socket(&self.directory, &last, AttemptId::new()),
        ];
        for socket in sockets {
            SocketAddr::from_pathname(socket).map_err(|error| {
                Error::invalid(format!(
                    "{} is too long a path for the sockets in it",
                    self.directory.display()
                ))
                .with_source(error)
            })?;
        }
        Ok(())
    }
}

// Runs the cluster until a signal or `stop` ends it. `ready` hears once every
// replica and ledger answers.
pub async fn serve(
    options: Options,
    mcp: Arc<dyn Mcp>,
    ready: oneshot::Sender<()>,
    stop: CancellationToken,
) -> Result<()> {
    options.check_paths()?;
    let directory = &options.directory;
    files::private_directory(directory)?;
    if fs::read_dir(directory)?.next().is_some() {
        return Err(Error::conflict(format!(
            "{} has to be empty",
            directory.display()
        )));
    }

    let seal = directory.join("seal");
    SealingKey::generate(&seal)?;
    let config = Config {
        state_dir: options.controller(),
        runtime: RuntimeOptions::none(),
        socket: options.api(),
        seal_file: Some(seal),
        registry_http_loopback: Vec::new(),
        registry_ca: Vec::new(),
        api_listen: None,
        ssh_listen: None,
        beside: Beside::Simulated(Box::new(move |cluster, authority| {
            ServiceTask::spawn("simulated workers", |ending| async move {
                tokio::select! {
                    () = ending.cancelled() => Ok(()),
                    () = stop.cancelled() => Ok(()),
                    ended = simulate(&options, &cluster, &authority, ready) => ended,
                }
            })
        })),
        mcp,
    };
    daemon::serve(config).await?;
    Ok(())
}

async fn simulate(
    options: &Options,
    cluster: &Service,
    authority: &Authority,
    ready: oneshot::Sender<()>,
) -> Result<()> {
    let links = Links::default();
    let mut running = JoinSet::new();
    for number in 0..options.workers.get() {
        let root = StateRoot::new(options.directory.join(format!("worker-{number}")));
        let worker = join(cluster, &root, &links).await?;
        let directory = options.directory.clone();
        running.spawn(async move { worker.run(&directory).await });
    }

    setup::add_image(authority, options)?;
    let deploying = async {
        setup::deploy(&options.api(), options).await?;
        // Whoever waited for it may be gone.
        let _ = ready.send(());
        future::pending::<Result<()>>().await
    };
    tokio::select! {
        ended = deploying => ended,
        Some(ended) = running.join_next() => match ended? {
            Err(error) => Err(error),
            Ok(never) => match never {},
        },
    }
}

// Makes a worker a member once the controller leads.
async fn join(cluster: &Service, root: &StateRoot, links: &Links) -> Result<Worker> {
    files::private_directory(root)?;
    loop {
        match Worker::join(cluster, root.clone(), links).await {
            Err(error) if error.category() == Category::Busy => {
                time::sleep(RETRY_INTERVAL).await;
            }
            joined => return joined,
        }
    }
}
