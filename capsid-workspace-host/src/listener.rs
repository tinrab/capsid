use std::{collections::BTreeMap, fs, path::PathBuf, sync::Arc};

use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{NOBODY, ServiceTask, StateRoot, net};
use capsid_model::{AttemptId, Instance, ProcessIdentity, RuntimeMode};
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

// Listens for each attempt the feed selects, with `host_connections` shared
// by all of them.
pub fn listen<G: AttemptGateway>(
    root: StateRoot,
    mode: RuntimeMode,
    gateway: Arc<G>,
    host_connections: usize,
) -> (InstanceFeed, ServiceTask<Error>) {
    let (instances, updates) = watch::channel(Vec::<Instance>::new());
    let watch = Watch {
        root,
        mode,
        gateway,
        host: Arc::new(Semaphore::new(host_connections)),
    };
    let task = ServiceTask::spawn(G::NAME, move |stop| watch.run(updates, stop));
    (InstanceFeed::new(instances, G::SERVES_STOPPING), task)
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
    let result = net::serve_with_permits(
        listener,
        Arc::new(Semaphore::new(connections)),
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
            let permit = net::admit(&host, "host connection");
            async move {
                let _permit = permit?;
                connection(gateway, attempt, stream).await
            }
        },
    )
    .await;
    if let Err(error) = result {
        diagnostic::error!("{} {id}: {}", G::NAME, error.report());
    }

    let _ = fs::remove_file(path);
}

async fn connection<G: AttemptGateway>(
    gateway: Arc<G>,
    attempt: Arc<Attempt>,
    stream: UnixStream,
) -> Result<()> {
    let credentials = stream.peer_cred()?;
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
    gateway.serve(attempt, stream).await
}
