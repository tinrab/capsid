use std::{collections::BTreeMap, fs, path::PathBuf, pin::Pin, sync::Arc, time::Duration};

use capsid_attachment::{MAX_DATA_STREAMS, workspace::Source};
use capsid_client::Attachment;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{NOBODY, net, with_deadline};
use capsid_model::{
    AttemptId, Instance, ProcessIdentity, RuntimeMode, api::route, cluster::WorkerSession,
};
use capsid_protocol::{
    VERSION,
    ports::WORKSPACE_CLIENT,
    workspace::{self, ClientRequest, DataResponse},
};
use capsid_worker::InstanceFeed;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{UnixListener, UnixStream},
    sync::{Semaphore, watch},
    task::{self, JoinHandle, JoinSet},
};
use tokio_util::sync::CancellationToken;

use crate::{data, storage};

const OPEN_TIMEOUT: Duration = Duration::from_secs(8);

const MAX_LISTENERS: usize = 128;

const MAX_SOURCE_FRAME_BYTES: usize = 4096;

pub type Connection = Pin<Box<dyn Future<Output = Result<Attachment>> + Send>>;

// Opens a workspace data stream through the cluster for a worker's session.
pub type Connector = Arc<dyn Fn(WorkerSession, Source) -> Connection + Send + Sync>;

#[derive(Clone)]
pub enum Endpoint {
    Local(PathBuf),
    Worker(Connector),
}

pub struct Service {
    handle: InstanceFeed,
    session: watch::Sender<Option<WorkerSession>>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

struct Listener {
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

impl Service {
    pub fn start(root: PathBuf, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (instances, updates) = watch::channel(Vec::<Instance>::new());
        let (session, current) = watch::channel(None);
        let stop = CancellationToken::new();
        let task = task::spawn(
            Watch {
                root,
                mode,
                endpoint,
                session: current,
                permits: Arc::new(Semaphore::new(MAX_DATA_STREAMS)),
                stop: stop.clone(),
            }
            .run(updates),
        );
        Self {
            handle: InstanceFeed::new(instances),
            session,
            stop,
            task,
        }
    }

    pub fn handle(&self) -> InstanceFeed {
        self.handle.clone()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        self.session.send_replace(session);
    }

    pub async fn shutdown(mut self) {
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
        let result =
            task::spawn_blocking(move || storage::execution_endpoint(&directory, &value)).await;
        let Ok(Ok((channel, process))) = result else {
            return None;
        };
        let path = channel.listener(WORKSPACE_CLIENT);
        let uid = if self.mode == RuntimeMode::Jailed {
            NOBODY
        } else {
            rustix::process::geteuid().as_raw()
        };
        let listener = match net::bind_socket_for(&path, uid) {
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
        let task = task::spawn(accept(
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
    let _ = fs::remove_file(path);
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

async fn forward(context: Context, mut guest: UnixStream) -> Result<()> {
    let peer = guest.peer_cred()?;
    if peer.uid() != context.uid
        || peer.pid().and_then(|pid| u32::try_from(pid).ok()) != Some(context.process.pid)
        || !capsid_host::process_is_live(&context.process)?
    {
        return Err(Error::denied("workspace source is not the owned VMM"));
    }

    let opened = with_deadline(OPEN_TIMEOUT, "workspace source admission", async {
        let count = guest.read_u32().await? as usize;
        if count == 0 || count > MAX_SOURCE_FRAME_BYTES {
            return Err(Error::invalid("invalid workspace source frame"));
        }

        let mut bytes = vec![0; count];
        guest.read_exact(&mut bytes).await?;
        let request: ClientRequest = serde_json::from_slice(&bytes)?;
        if request.version != VERSION {
            return Err(Error::unsupported("unsupported workspace source protocol"));
        }

        let source = Source {
            instance: context.instance.id,
            attempt: context.instance.attempt,
            attachment: request.attachment,
            grant: request.grant,
        };
        let (_, process) = storage::execution_endpoint(&context.root, &context.instance)?;
        if process != context.process {
            return Err(Error::denied("workspace source VM changed"));
        }

        let stream = match &context.endpoint {
            Endpoint::Local(path) => {
                data::http_open(
                    UnixStream::connect(path).await?,
                    route::WORKSPACE_DATA,
                    &source,
                )
                .await?
            }
            Endpoint::Worker(connect) => {
                let session = (*context.session.borrow())
                    .ok_or_else(|| Error::internal("workspace source worker is disconnected"))?;
                connect(session, source).await?
            }
        };
        let mut response = Vec::new();
        capsid_protocol::write_frame(
            &mut response,
            &DataResponse::Connected {
                grant: source.grant,
            },
        )?;
        guest.write_all(&response).await?;
        Ok::<_, Error>(stream)
    })
    .await??;
    let mut backend = opened;
    Ok(net::relay_until_eof(&mut guest, &mut backend).await?)
}
