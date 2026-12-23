use std::{collections::BTreeMap, fs, os::fd::OwnedFd, path::PathBuf, sync::Arc};

use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{NOBODY, ServiceTask, StateRoot, net};
use capsid_model::{AttemptId, Instance, ProcessIdentity, RuntimeMode, cluster::WorkerSession};
use capsid_protocol::forwarding::GUEST_TIMEOUT;
use capsid_relay::Streams;
use capsid_worker::InstanceFeed;
use rustix::process;
use tokio::{
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task,
};
use tokio_util::sync::CancellationToken;

use crate::{conversion::to_u32, storage};

// A live attempt whose VMM reaches a host gateway through a socket the
// gateway listens on.
pub struct Attempt {
    pub instance: Instance,

    pub process: ProcessIdentity,

    // The socket's owner, as which the VMM runs.
    pub uid: u32,
}

// What the kernel reports of a connecting process.
#[derive(Debug, Clone, Copy)]
pub struct Peer {
    pub uid: u32,

    pub pid: Option<u32>,
}

// A host service that each live attempt's VMM reaches on a vsock port.
pub trait AttemptGateway: Send + Sync + 'static {
    const NAME: &'static str;

    const PORT: u32;

    // Attempts served at once.
    const MAX_ATTEMPTS: usize;

    // Whether an instance that was told to stop is served until it ends.
    const SERVES_STOPPING: bool;

    // Connections an instance's attempt holds at once.
    fn connections(&self, instance: &Instance) -> usize;

    // Whether a connecting peer is the attempt's VMM; each gateway decides
    // which runtimes it serves and how strictly it matches the process.
    fn admits(&self, attempt: &Attempt, peer: Peer) -> Result<bool>;

    fn serve(
        self: Arc<Self>,
        attempt: Arc<Attempt>,
        stream: UnixStream,
    ) -> impl Future<Output = Result<()>> + Send + 'static;
}

// A gateway at work: it listens for each attempt that its feed selects, and
// calls the controller that its worker's session names.
pub struct GatewayService {
    name: &'static str,

    handle: InstanceFeed,

    session: watch::Sender<Option<WorkerSession>>,

    task: ServiceTask<Error>,
}

impl GatewayService {
    // Every attempt's connections share `host_connections`.
    pub fn start<G: AttemptGateway>(
        root: StateRoot,
        mode: RuntimeMode,
        host_connections: usize,
        gateway: impl FnOnce(watch::Receiver<Option<WorkerSession>>) -> G,
    ) -> Self {
        let (session, current) = watch::channel(None);
        let (instances, updates) = watch::channel(Vec::<Instance>::new());
        let watch = Watch {
            root,
            mode,
            gateway: Arc::new(gateway(current)),
            host: Arc::new(Semaphore::new(host_connections)),
        };
        Self {
            name: G::NAME,
            handle: InstanceFeed::new(instances, G::SERVES_STOPPING),
            session,
            task: ServiceTask::spawn(G::NAME, move |stop| watch.run(updates, stop)),
        }
    }

    pub fn handle(&self) -> InstanceFeed {
        self.handle.clone()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        self.session.send_replace(session);
    }

    pub fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("{}: {}", self.name, error.report());
        }
    }
}

struct Watch<G> {
    root: StateRoot,

    mode: RuntimeMode,

    gateway: Arc<G>,

    host: Arc<Semaphore>,
}

impl<G: AttemptGateway> Watch<G> {
    async fn run(
        self,
        mut updates: watch::Receiver<Vec<Instance>>,
        stop: CancellationToken,
    ) -> Result<()> {
        let mut listeners = BTreeMap::<AttemptId, ServiceTask<Error>>::new();
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                result = updates.changed() => if result.is_err() { break },
            }
            let selected = updates.borrow_and_update().clone();
            listeners.retain(|attempt, _| selected.iter().any(|value| value.attempt == *attempt));
            for instance in selected {
                if listeners.contains_key(&instance.attempt) || listeners.len() >= G::MAX_ATTEMPTS {
                    continue;
                }

                let attempt = instance.attempt;
                if let Some(listener) = self.listen(instance).await {
                    listeners.insert(attempt, listener);
                }
            }
        }

        for (_, listener) in listeners {
            listener.shutdown().await?;
        }
        Ok(())
    }

    async fn listen(&self, instance: Instance) -> Option<ServiceTask<Error>> {
        let (directory, value) = (self.root.clone(), instance.clone());
        let located =
            task::spawn_blocking(move || storage::execution_endpoint(&directory, &value)).await;
        // The VM may not be live yet; the next update retries.
        let Ok(Ok((channel, process))) = located else {
            return None;
        };
        let path = channel.listener(G::PORT);
        let uid = if self.mode == RuntimeMode::Jailed {
            NOBODY
        } else {
            process::geteuid().as_raw()
        };
        let listener = match net::bind_socket_for(&path, uid) {
            Ok(listener) => listener,
            Err(error) => {
                diagnostic::error!("{} {}: {}", G::NAME, instance.attempt, error.report());
                return None;
            }
        };
        let attempt = Arc::new(Attempt {
            instance,
            process,
            uid,
        });
        let (gateway, host) = (Arc::clone(&self.gateway), Arc::clone(&self.host));
        Some(ServiceTask::spawn(G::NAME, move |stop| async move {
            accept(listener, path, attempt, gateway, host, stop).await;
            Ok(())
        }))
    }
}

async fn accept<G: AttemptGateway>(
    listener: UnixListener,
    path: PathBuf,
    attempt: Arc<Attempt>,
    gateway: Arc<G>,
    host: Arc<Semaphore>,
    stop: CancellationToken,
) {
    let id = attempt.instance.attempt;
    let connections = gateway.connections(&attempt.instance);
    let streams = Streams::new(connections);
    net::serve_with_permits(
        listener,
        // Each stream may come back on another connection.
        Arc::new(Semaphore::new(2 * connections)),
        stop,
        G::NAME,
        || {
            diagnostic::warning!(
                "{} {id}: the attempt's connection limit is reached",
                G::NAME
            );
        },
        move |stream| {
            let (attempt, gateway) = (Arc::clone(&attempt), Arc::clone(&gateway));
            let (streams, host) = (streams.clone(), Arc::clone(&host));
            async move { connection(gateway, attempt, streams, host, stream).await }
        },
    )
    .await;
    let _ = fs::remove_file(path);
}

async fn connection<G: AttemptGateway>(
    gateway: Arc<G>,
    attempt: Arc<Attempt>,
    streams: Streams,
    host: Arc<Semaphore>,
    mut connection: UnixStream,
) -> Result<()> {
    let credentials = connection.peer_cred()?;
    let peer = Peer {
        uid: credentials.uid(),
        pid: credentials
            .pid()
            .map(|pid| to_u32(pid, "peer pid"))
            .transpose()?,
    };
    if !gateway.admits(&attempt, peer)? || !capsid_host::process_is_live(&attempt.process)? {
        return Err(Error::denied(format!(
            "a {} connection is not from the attempt's VMM",
            G::NAME
        )));
    }

    let open = capsid_host::with_deadline(
        GUEST_TIMEOUT,
        "guest stream",
        net::read_frame(&mut connection),
    )
    .await??;
    let connection = connection.into_std()?;
    connection.set_nonblocking(false)?;
    let wire = OwnedFd::from(connection);
    // One that resumes a stream leaves it with whoever serves that stream.
    let Some(stream) = streams.admit(open, wire.into())? else {
        return Ok(());
    };
    let _permit = net::admit(&host, "host connection")?;
    stream.set_nonblocking(true)?;
    gateway.serve(attempt, UnixStream::from_std(stream)?).await
}
