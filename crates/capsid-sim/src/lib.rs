mod lifecycle;
mod links;
mod network;
mod process;
mod program;
mod sandbox;
mod setup;
mod worker;

use std::{
    fs, future,
    net::{Ipv4Addr, SocketAddr},
    num::{NonZeroU8, NonZeroU16},
    os::unix::net::SocketAddr as UnixAddress,
    path::{Path, PathBuf},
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
use capsid_model::{AttemptId, Name, private_network::ServicePort};
use tokio::{net::TcpListener, sync::oneshot, task::JoinSet, time};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub use crate::program::{COMMAND, Stage, run};
use crate::{links::Links, network::Ports, process::Shared, worker::Worker};

const RETRY_INTERVAL: Duration = Duration::from_millis(20);

// A cluster to simulate, with one service.
pub struct Options {
    // Where the state and the sockets go, which has to be empty.
    pub directory: PathBuf,

    pub workers: NonZeroU8,

    pub name: Name,

    pub replicas: NonZeroU16,

    // Ledgers that every replica may append to.
    pub ledgers: Vec<Name>,

    // Buckets that every replica may read and write.
    pub buckets: Vec<Name>,

    // How long a replica that is to stop may take to hand over.
    pub handover_ms: u64,

    // What each replica runs; without it, a replica is only a socket.
    pub program: Option<Program>,
}

pub struct Program {
    pub argv: Vec<String>,

    // Where the replicas listen for each other, as `NAME:PORT` and `0.NAME`,
    // and for this machine.
    pub port: Option<NonZeroU16>,

    // A directory of this machine in whose place each replica finds a volume of its
    // own, which may start empty.
    pub volume: Option<PathBuf>,

    // The directory that gets what each replica prints, in `NAME.log`, instead
    // of standard error.
    pub logs: Option<PathBuf>,
}

// Hears where this machine reaches the port of each replica, in the order of
// their numbers, once every replica and ledger answers.
pub type Ready = oneshot::Sender<Vec<SocketAddr>>;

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
        self.names()
            .map(|name| self.directory.join(format!("{name}.sock")))
            .collect()
    }

    // Where the replicas serve each other, if they do.
    fn service(&self) -> Result<Option<ServicePort>> {
        let Some(port) = self.program.as_ref().and_then(|program| program.port) else {
            return Ok(None);
        };
        Ok(Some(ServicePort {
            service: self.name.as_str().parse()?,
            port,
        }))
    }

    fn names(&self) -> impl Iterator<Item = String> {
        (0..self.replicas.get()).map(|ordinal| format!("{}-{ordinal}", self.name))
    }

    fn volume(&self) -> Option<&Path> {
        self.program.as_ref()?.volume.as_deref()
    }

    fn check_volume(&self) -> Result<()> {
        match self.volume() {
            Some(path) if !path.is_absolute() || !path.is_dir() => Err(Error::invalid(format!(
                "{} has to be the absolute path of a directory of this machine; each replica finds its volume there instead",
                path.display()
            ))),
            _ => Ok(()),
        }
    }

    // The path of a socket has little room, which a deep directory takes up.
    fn check_paths(&self) -> Result<()> {
        let last = format!("{}-{}", self.name, self.replicas);
        let sockets = [
            self.controller().cluster().socket(),
            sandbox::ports(&sandbox::socket(&self.directory, &last, AttemptId::new())),
        ];
        for socket in sockets {
            UnixAddress::from_pathname(socket).map_err(|error| {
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

// Runs the cluster until a signal or `stop` ends it, and returns once no program
// runs any more.
pub async fn serve(
    options: Options,
    mcp: Arc<dyn Mcp>,
    ready: Ready,
    stop: CancellationToken,
) -> Result<()> {
    options.check_paths()?;
    options.check_volume()?;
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
    let tasks = TaskTracker::new();
    let workers = tasks.clone();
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
                    ended = simulate(&options, &cluster, &authority, ready, &workers) => ended,
                }
            })
        })),
        mcp,
    };
    let served = daemon::serve(config).await;
    // The caller may remove the directory, in which the programs write.
    tasks.close();
    tasks.wait().await;
    served?;
    Ok(())
}

async fn simulate(
    options: &Options,
    cluster: &Service,
    authority: &Authority,
    ready: Ready,
    tasks: &TaskTracker,
) -> Result<()> {
    let links = Links::default();
    let ports = Ports::default();
    let mut running = JoinSet::new();
    for number in 0..options.workers.get() {
        let root = StateRoot::new(options.directory.join(format!("worker-{number}")));
        let programs = options.program.as_ref().map(|program| Shared {
            ports: ports.clone(),
            logs: program.logs.clone(),
            tasks: tasks.clone(),
        });
        let worker = join(cluster, &root, &links, programs).await?;
        let directory = options.directory.clone();
        running.spawn(tasks.track_future(async move { worker.run(&directory).await }));
    }

    setup::add_image(authority, options)?;
    let deploying = async {
        setup::deploy(&options.api(), options).await?;
        // Whoever waited for it may be gone.
        let _ = ready.send(expose(options, &ports).await?);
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

// Opens a port of this machine for that of each replica.
async fn expose(options: &Options, ports: &Ports) -> Result<Vec<SocketAddr>> {
    let mut addresses = Vec::new();
    let Some(port) = options.program.as_ref().and_then(|program| program.port) else {
        return Ok(addresses);
    };
    for name in options.names() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        addresses.push(listener.local_addr()?);
        tokio::spawn(ports.clone().expose(listener, name, port));
    }
    Ok(addresses)
}

// Makes a worker a member once the controller leads.
async fn join(
    cluster: &Service,
    root: &StateRoot,
    links: &Links,
    programs: Option<Shared>,
) -> Result<Worker> {
    files::private_directory(root)?;
    loop {
        match Worker::join(cluster, root.clone(), links, programs.clone()).await {
            Err(error) if error.category() == Category::Busy => {
                time::sleep(RETRY_INTERVAL).await;
            }
            joined => return joined,
        }
    }
}
