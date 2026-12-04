use std::sync::{Arc, Weak, mpsc};

use capsid_model::{ProjectId, access::Principal};
use capsid_store::Commits;
use tokio::sync::oneshot;

use super::{
    Job, Request,
    request::{self, Reply},
};
use capsid_error::{Error, Result};

const CONTROL_QUEUE: usize = 128;

#[derive(Clone)]
pub(crate) struct Channel(Arc<mpsc::SyncSender<Job>>);

impl Channel {
    pub(crate) fn create() -> (Self, mpsc::Receiver<Job>) {
        let (sender, receiver) = mpsc::sync_channel(CONTROL_QUEUE);
        (Self(Arc::new(sender)), receiver)
    }

    // Runs a request with every project in view, for the daemon's own callers.
    pub(crate) async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        self.call_as(None, None, request).await
    }

    // Runs a request whose names resolve in `scope`, or in every project with `None`.
    pub(crate) async fn call_as<R: Request>(
        &self,
        scope: Option<ProjectId>,
        actor: Option<Principal>,
        request: R,
    ) -> Result<R::Reply> {
        let response = enqueue(&self.0, scope, actor, request)?;
        response.await.map_err(|_| stopped())?
    }

    // Enqueues without waiting for the reply, for callers that cannot block, such as `Drop`.
    pub(crate) fn send<R: Request>(&self, request: R) -> Result<()> {
        enqueue(&self.0, None, None, request).map(drop)
    }

    pub(crate) fn execution(&self, commits: Arc<Commits>) -> ExecutionHandle {
        ExecutionHandle {
            sender: Arc::downgrade(&self.0),
            commits,
        }
    }
}

// The cluster's handle on the actor: it does not keep the actor alive.
#[derive(Clone)]
pub(crate) struct ExecutionHandle {
    sender: Weak<mpsc::SyncSender<Job>>,

    pub(crate) commits: Arc<Commits>,
}

impl ExecutionHandle {
    pub(crate) fn call_blocking<R: Request>(&self, request: R) -> Result<R::Reply> {
        let sender = self.sender.upgrade().ok_or_else(stopped)?;
        enqueue(&sender, None, None, request)?
            .blocking_recv()
            .map_err(|_| stopped())?
    }
}

fn enqueue<R: Request>(
    sender: &mpsc::SyncSender<Job>,
    scope: Option<ProjectId>,
    actor: Option<Principal>,
    request: R,
) -> Result<oneshot::Receiver<Result<R::Reply>>> {
    let (reply, response): (Reply<R::Reply>, _) = oneshot::channel();
    sender
        .try_send(request::job(scope, actor, request, reply))
        .map_err(|_| Error::busy("control queue is full or the controller is unavailable"))?;
    Ok(response)
}

fn stopped() -> Error {
    Error::busy("controller stopped before responding; mutation outcome may be uncertain")
}
