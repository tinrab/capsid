use std::{
    collections::BTreeMap,
    fs::Permissions,
    io,
    os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use cell_model::{AttemptId, DesiredState, Instance, NodeId, ProcessIdentity};
use cell_protocol::{
    ErrorReport,
    workspace::{self, ClientRequest, DataResponse},
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use cell_model::cluster::WorkerSession;
use cell_model::api::route;
use cell_model::RuntimeMode;

use super::data::Source;
use crate::{
    diagnostic, host,
    net::{self, Attachment},
};

const OPEN_TIMEOUT: Duration = Duration::from_secs(8);

const MAX_LISTENERS: usize = 128;

#[derive(Clone)]
pub(crate) struct Handle(watch::Sender<Vec<Instance>>);

impl Handle {
    pub(crate) fn update(&self, instances: &[Instance], node: NodeId) {
        let selected: Vec<_> = instances
            .iter()
            .filter(|value| {
                value.desired == DesiredState::Running
                    && value.worker.is_none_or(|owner| owner == node)
            })
            .cloned()
            .collect();
        self.0.send_replace(selected);
    }
}

pub(crate) type Connection = Pin<Box<dyn Future<Output = io::Result<Attachment>> + Send>>;

// Opens a workspace data stream through the cluster for a worker's session.
pub(crate) type Connector = Arc<dyn Fn(WorkerSession, Source) -> Connection + Send + Sync>;

#[derive(Clone)]
pub(crate) enum Endpoint {
    Local(PathBuf),
    Worker(Connector),
}

pub(crate) struct Service {
    handle: Handle,
    session: watch::Sender<Option<WorkerSession>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

struct Listener {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

impl Service {
    pub(crate) fn start(root: PathBuf, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (instances, updates) = watch::channel(Vec::<Instance>::new());
        let (session, current) = watch::channel(None);
        let stop = CancellationToken::new();
        let task = tokio::spawn(
            Watch {
                root,
                mode,
                endpoint,
                session: current,
                permits: Arc::new(Semaphore::new(super::data::GLOBAL_LIMIT)),
                stop: stop.clone(),
            }
            .run(updates),
        );
        Self {
            handle: Handle(instances),
            session,
            stop,
            task,
        }
    }

    pub(crate) fn handle(&self) -> Handle {
        self.handle.clone()
    }

    pub(crate) fn update(&self, session: Option<WorkerSession>) {
        self.session.send_replace(session);
    }

    pub(crate) async fn shutdown(mut self) {
        self.stop.cancel();
        let _ = (&mut self.task).await;
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

struct Watch {
    root: PathBuf,
    mode: RuntimeMode,
    endpoint: Endpoint,
    session: watch::Receiver<Option<WorkerSession>>,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
}

impl Watch {
    async fn run(self, mut updates: watch::Receiver<Vec<Instance>>) {
        let mut listeners = BTreeMap::<AttemptId, Listener>::new();
        loop {
            tokio::select! {
                _ = self.stop.cancelled() => break,
                result = updates.changed() => {
                    if result.is_err() {
                        break;
                    }
                }
            }
            let selected = updates.borrow_and_update().clone();
            listeners.retain(|attempt, _| selected.iter().any(|value| value.attempt == *attempt));
            for instance in selected {
                if listeners.contains_key(&instance.attempt) || listeners.len() >= MAX_LISTENERS {
                    continue;
                }

                let attempt = instance.attempt;
                if let Some(listener) = self.listen(instance).await {
                    listeners.insert(attempt, listener);
                }
            }
        }
        for (_, mut listener) in listeners {
            listener.stop.cancel();
            let _ = (&mut listener.task).await;
        }
    }

    async fn listen(&self, instance: Instance) -> Option<Listener> {
        let directory = self.root.clone();
        let value = instance.clone();
        let result = tokio::task::spawn_blocking(move || {
            super::storage::execution_endpoint(&directory, &value)
        })
        .await;
        let Ok(Ok((channel, process))) = result else {
            return None;
        };
        let path = channel.listener(cell_protocol::ports::WORKSPACE_CLIENT);
        let uid = if self.mode == RuntimeMode::Jailed {
            host::NOBODY
        } else {
            rustix::process::geteuid().as_raw()
        };
        let listener = match bind(&path, uid) {
            Ok(listener) => listener,
            Err(error) => {
                diagnostic::error!("workspace gateway {}: {}", instance.attempt, error.report());
                return None;
            }
        };
        let stop = self.stop.child_token();
        let context = Context {
            root: self.root.clone(),
            endpoint: self.endpoint.clone(),
            session: self.session.clone(),
            instance,
            process,
            uid,
        };
        let task = tokio::spawn(accept(
            listener,
            path,
            context,
            Arc::clone(&self.permits),
            stop.clone(),
        ));
        Some(Listener { stop, task })
    }
}

async fn accept(
    listener: UnixListener,
    path: PathBuf,
    context: Context,
    permits: Arc<Semaphore>,
    stop: CancellationToken,
) {
    let mut connections = JoinSet::new();
    let slots = Arc::new(Semaphore::new(workspace::MAX_MOUNTS));
    loop {
        tokio::select! {
            _ = stop.cancelled() => break,
            result = listener.accept() => {
                let Ok((stream, _)) = result else {
                    break;
                };
                let Ok(global) = Arc::clone(&permits).try_acquire_owned() else {
                    continue;
                };
                let Ok(local) = Arc::clone(&slots).try_acquire_owned() else {
                    continue;
                };
                let context = context.clone();
                connections.spawn(async move {
                    let (_global, _local) = (global, local);
                    if let Err(error) = forward(context, stream).await {
                        diagnostic::error!("workspace source: {}", error.report());
                    }
                });
            }
            _ = connections.join_next(), if !connections.is_empty() => {}
        }
    }

    connections.abort_all();
    while connections.join_next().await.is_some() {}
    let _ = std::fs::remove_file(path);
}

fn bind(path: &Path, uid: u32) -> io::Result<UnixListener> {
    if path.try_exists()? {
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.file_type().is_socket() || metadata.uid() != uid {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace gateway path is not an owned socket",
            ));
        }

        std::fs::remove_file(path)?;
    }

    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, Permissions::from_mode(0o600))?;
    if uid != rustix::process::geteuid().as_raw() {
        std::os::unix::fs::chown(path, Some(uid), Some(uid))?;
    }
    Ok(listener)
}

#[derive(Clone)]
struct Context {
    root: PathBuf,
    endpoint: Endpoint,
    session: watch::Receiver<Option<WorkerSession>>,
    instance: Instance,
    process: ProcessIdentity,
    uid: u32,
}

async fn forward(context: Context, mut guest: UnixStream) -> io::Result<()> {
    let peer = guest.peer_cred()?;
    if peer.uid() != context.uid
        || peer.pid().and_then(|pid| u32::try_from(pid).ok()) != Some(context.process.pid)
        || !host::process_is_live(&context.process)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace source is not the owned VMM",
        ));
    }

    let opened = tokio::time::timeout(OPEN_TIMEOUT, async {
        let count = guest.read_u32().await? as usize;
        if count == 0 || count > 4096 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid workspace source frame",
            ));
        }

        let mut bytes = vec![0; count];
        guest.read_exact(&mut bytes).await?;
        let request: ClientRequest = serde_json::from_slice(&bytes)?;
        if request.version != cell_protocol::VERSION {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "unsupported workspace source protocol",
            ));
        }

        let source = Source {
            instance: context.instance.id,
            attempt: context.instance.attempt,
            attachment: request.attachment.parse().map_err(io::Error::other)?,
            grant: request.grant.parse().map_err(io::Error::other)?,
        };
        let (socket, process) =
            super::storage::execution_endpoint(&context.root, &context.instance)?;
        let _ = socket;
        if process != context.process {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace source VM changed",
            ));
        }

        let stream = match &context.endpoint {
            Endpoint::Local(path) => {
                super::data::http_open(
                    UnixStream::connect(path).await?,
                    route::WORKSPACE_DATA,
                    &source,
                )
                .await?
            }
            Endpoint::Worker(connect) => {
                let session = (*context.session.borrow()).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "workspace source worker is disconnected",
                    )
                })?;
                connect(session, source).await?
            }
        };
        let mut response = Vec::new();
        cell_protocol::write_frame(
            &mut response,
            &DataResponse::Connected {
                grant: source.grant,
            },
        )?;
        guest.write_all(&response).await?;
        Ok::<_, io::Error>(stream)
    })
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "workspace source admission timed out",
        )
    })??;
    let mut backend = opened;
    net::relay_until_eof(&mut guest, &mut backend).await
}
