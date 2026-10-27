//! Host-owned per-VM vsock listeners derive the source from the live VMM peer.

use std::collections::BTreeMap;
use std::io;
use std::os::unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cell_protocol::workspace::{self, ClientRequest, DataResponse};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::data::Source;
use crate::cluster::sessions::Session;
use crate::domain::{AttemptId, DesiredState, Instance, NodeId, ProcessIdentity};
use crate::supervisor::RuntimeMode;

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

#[derive(Clone)]
pub(crate) enum Endpoint {
    Local(PathBuf),
    Worker,
}

pub(crate) struct Service {
    handle: Handle,
    session: watch::Sender<Option<Session>>,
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
        let (instances, mut updates) = watch::channel(Vec::<Instance>::new());
        let (session, current) = watch::channel(None);
        let stop = CancellationToken::new();
        let stopping = stop.clone();
        let task = tokio::spawn(async move {
            let mut listeners = BTreeMap::<AttemptId, Listener>::new();
            let permits = Arc::new(Semaphore::new(super::data::GLOBAL_LIMIT));
            loop {
                tokio::select! {
                    _ = stopping.cancelled() => break,
                    result = updates.changed() => { if result.is_err() { break; } },
                }
                let selected = updates.borrow_and_update().clone();
                listeners
                    .retain(|attempt, _| selected.iter().any(|value| value.attempt == *attempt));
                for instance in selected {
                    if listeners.contains_key(&instance.attempt) || listeners.len() >= 128 {
                        continue;
                    }
                    let directory = root.clone();
                    let value = instance.clone();
                    let result = tokio::task::spawn_blocking(move || {
                        super::storage::execution_endpoint(&directory, &value)
                    })
                    .await;
                    let Ok(Ok((socket, process))) = result else {
                        continue;
                    };
                    let path =
                        socket.with_file_name(format!("vsock.sock_{}", workspace::CLIENT_PORT));
                    let uid = if mode == RuntimeMode::Jailed {
                        65534
                    } else {
                        rustix::process::geteuid().as_raw()
                    };
                    let listener = match bind(&path, uid) {
                        Ok(listener) => listener,
                        Err(error) => {
                            eprintln!("workspace gateway {}: {error}", instance.attempt);
                            continue;
                        }
                    };
                    let token = stopping.child_token();
                    let owner = token.clone();
                    let attempt = instance.attempt;
                    let context = Context {
                        root: root.clone(),
                        endpoint: endpoint.clone(),
                        session: current.clone(),
                        instance,
                        process,
                        uid,
                    };
                    let permits = Arc::clone(&permits);
                    let task = tokio::spawn(async move {
                        let mut connections = JoinSet::new();
                        let slots = Arc::new(Semaphore::new(workspace::MAX_MOUNTS));
                        loop {
                            tokio::select! {
                                _ = token.cancelled() => break,
                                result = listener.accept() => {
                                    let Ok((stream, _)) = result else { break; };
                                    let Ok(global) = Arc::clone(&permits).try_acquire_owned() else { continue; };
                                    let Ok(local) = Arc::clone(&slots).try_acquire_owned() else { continue; };
                                    let context = context.clone();
                                    connections.spawn(async move {
                                        let (_global, _local) = (global, local);
                                        if let Err(error) = forward(context, stream).await { eprintln!("workspace source: {error}"); }
                                    });
                                }
                                _ = connections.join_next(), if !connections.is_empty() => {},
                            }
                        }
                        connections.abort_all();
                        while connections.join_next().await.is_some() {}
                        let _ = std::fs::remove_file(path);
                    });
                    listeners.insert(attempt, Listener { stop: owner, task });
                }
            }
            for (_, mut listener) in listeners {
                listener.stop.cancel();
                let _ = (&mut listener.task).await;
            }
        });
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
    pub(crate) fn update(&self, session: Option<Session>) {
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

fn bind(path: &std::path::Path, uid: u32) -> io::Result<UnixListener> {
    if path.try_exists()? {
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.file_type().is_socket() || metadata.uid() != uid {
            return Err(io::Error::other(
                "workspace gateway path is not an owned socket",
            ));
        }
        std::fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    if uid != rustix::process::geteuid().as_raw() {
        std::os::unix::fs::chown(path, Some(uid), Some(uid))?;
    }
    Ok(listener)
}

#[derive(Clone)]
struct Context {
    root: PathBuf,
    endpoint: Endpoint,
    session: watch::Receiver<Option<Session>>,
    instance: Instance,
    process: ProcessIdentity,
    uid: u32,
}

async fn forward(context: Context, mut guest: UnixStream) -> io::Result<()> {
    let peer = guest.peer_cred()?;
    if peer.uid() != context.uid
        || peer.pid().and_then(|pid| u32::try_from(pid).ok()) != Some(context.process.pid)
        || !crate::host::process_is_live(&context.process)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace source is not the owned VMM",
        ));
    }
    let opened = tokio::time::timeout(Duration::from_secs(8), async {
        let count = guest.read_u32().await? as usize;
        if count == 0 || count > 4096 {
            return Err(io::Error::other("invalid workspace source frame"));
        }
        let mut bytes = vec![0; count];
        guest.read_exact(&mut bytes).await?;
        let request: ClientRequest = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        if request.version != workspace::MOUNT_VERSION {
            return Err(io::Error::other("unsupported workspace source protocol"));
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
            return Err(io::Error::other("workspace source VM changed"));
        }
        let stream = match &context.endpoint {
            Endpoint::Local(path) => {
                super::data::http_open(
                    UnixStream::connect(path).await?,
                    "/v1/workspace-data",
                    &source,
                )
                .await?
            }
            Endpoint::Worker => {
                let session = (*context.session.borrow()).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "workspace source worker is disconnected",
                    )
                })?;
                crate::cluster::workspaces::connect(&context.root, session, source).await?
            }
        };
        let mut response = Vec::new();
        cell_protocol::write_frame(
            &mut response,
            &DataResponse::Connected {
                grant: source.grant.to_string(),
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
    super::data::relay(&mut guest, &mut backend).await
}
