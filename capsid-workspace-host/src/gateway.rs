use std::{path::PathBuf, pin::Pin, sync::Arc, time::Duration};

use capsid_attachment::{MAX_DATA_STREAMS, workspace::Source};
use capsid_client::Attachment;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net, with_deadline};
use capsid_model::{RuntimeMode, api::route, cluster::WorkerSession};
use capsid_protocol::{
    VERSION,
    ports::WORKSPACE_CLIENT,
    workspace::{self, ClientRequest, DataResponse},
};
use capsid_worker::InstanceFeed;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::UnixStream,
    sync::watch,
};

use crate::{
    conversion::to_usize,
    data,
    listener::{Attempt, AttemptGateway, Peer, listen},
    storage,
};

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
    task: ServiceTask<Error>,
}

impl Service {
    pub fn start(root: StateRoot, mode: RuntimeMode, endpoint: Endpoint) -> Self {
        let (session, current) = watch::channel(None);
        let gateway = Gateway {
            root: root.clone(),
            endpoint,
            session: current,
        };
        let (handle, task) = listen(root, mode, Arc::new(gateway), MAX_DATA_STREAMS);
        Self {
            handle,
            session,
            task,
        }
    }

    pub fn handle(&self) -> InstanceFeed {
        self.handle.clone()
    }

    pub fn update(&self, session: Option<WorkerSession>) {
        self.session.send_replace(session);
    }

    pub async fn shutdown(self) {
        if let Err(error) = self.task.shutdown().await {
            diagnostic::error!("workspace gateway: {}", error.report());
        }
    }
}

struct Gateway {
    root: StateRoot,
    endpoint: Endpoint,
    session: watch::Receiver<Option<WorkerSession>>,
}

impl AttemptGateway for Gateway {
    const NAME: &'static str = "workspace gateway";

    const PORT: u32 = WORKSPACE_CLIENT;

    const MAX_ATTEMPTS: usize = MAX_LISTENERS;

    const ATTEMPT_CONNECTIONS: usize = workspace::MAX_MOUNTS;

    // Workspaces mount only in Firecracker, so the peer is always the VMM
    // itself, running as the socket's owner.
    fn admits(&self, attempt: &Attempt, peer: Peer) -> Result<bool> {
        Ok(peer.uid == attempt.uid && peer.pid == Some(attempt.process.pid))
    }

    async fn serve(self: Arc<Self>, attempt: Arc<Attempt>, stream: UnixStream) -> Result<()> {
        forward(&self, &attempt, stream).await
    }
}

async fn forward(gateway: &Gateway, attempt: &Attempt, mut guest: UnixStream) -> Result<()> {
    let opened = with_deadline(OPEN_TIMEOUT, "workspace source admission", async {
        let count = to_usize(guest.read_u32().await?, "workspace source frame")?;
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
            instance: attempt.instance.id,
            attempt: attempt.instance.attempt,
            attachment: request.attachment,
            grant: request.grant,
        };
        let (_, process) = storage::execution_endpoint(&gateway.root, &attempt.instance)?;
        if process != attempt.process {
            return Err(Error::denied("workspace source VM changed"));
        }

        let stream = match &gateway.endpoint {
            Endpoint::Local(path) => {
                data::http_open(
                    UnixStream::connect(path).await?,
                    route::WORKSPACE_DATA,
                    &source,
                )
                .await?
            }
            Endpoint::Worker(connect) => {
                let session = (*gateway.session.borrow())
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
