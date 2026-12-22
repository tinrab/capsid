use std::{pin::Pin, sync::Arc, time::Duration};

use capsid_attachment::{MAX_DATA_STREAMS, workspace::Source};
use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, with_deadline};
use capsid_model::{Instance, RuntimeMode, cluster::WorkerSession};
use capsid_protocol::{
    VERSION,
    ports::WORKSPACE_CLIENT,
    workspace::{self, ClientRequest, DataResponse},
};
use tokio::{net::UnixStream, sync::watch};

use crate::{
    listener::{Attempt, AttemptGateway, GatewayService, Peer},
    storage,
};

const OPEN_TIMEOUT: Duration = Duration::from_secs(8);

const MAX_LISTENERS: usize = 128;

pub type Connection = Pin<Box<dyn Future<Output = Result<Attachment>> + Send>>;

// Opens a workspace data stream through the cluster for a worker's session.
pub type Connector = Arc<dyn Fn(WorkerSession, Source) -> Connection + Send + Sync>;

pub fn start(root: StateRoot, mode: RuntimeMode, connect: Connector) -> GatewayService {
    GatewayService::start(root.clone(), mode, MAX_DATA_STREAMS, |session| Gateway {
        root,
        connect,
        session,
    })
}

struct Gateway {
    root: StateRoot,

    connect: Connector,

    session: watch::Receiver<Option<WorkerSession>>,
}

impl AttemptGateway for Gateway {
    const NAME: &'static str = "workspace gateway";

    const PORT: u32 = WORKSPACE_CLIENT;

    const MAX_ATTEMPTS: usize = MAX_LISTENERS;

    const SERVES_STOPPING: bool = false;

    fn connections(&self, _: &Instance) -> usize {
        workspace::MAX_MOUNTS
    }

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
    let mut backend = with_deadline(OPEN_TIMEOUT, "workspace source admission", async {
        let request: ClientRequest = net::read_frame(&mut guest).await?;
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

        let session = (*gateway.session.borrow())
            .ok_or_else(|| Error::busy("workspace source worker is disconnected"))?;
        let stream = (gateway.connect)(session, source).await?;
        let response = DataResponse::Connected {
            grant: source.grant,
        };
        net::write_frame(&mut guest, &response).await?;
        Ok::<_, Error>(stream)
    })
    .await??;
    Ok(net::relay_until_eof(&mut guest, &mut backend).await?)
}
