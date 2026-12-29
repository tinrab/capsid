use std::sync::{
    Arc, Weak,
    mpsc::{self, TrySendError},
};

use capsid_authority::Commits;
use capsid_error::{Error, Result};
use capsid_model::project::MAX_SESSIONS;
use capsid_store::Requester;
use tokio::sync::oneshot;

use crate::request::{self, Job, Reply, Request};

// Every session starts with a request.
const CONTROL_QUEUE: usize = MAX_SESSIONS;

#[derive(Clone)]
pub struct Channel(Arc<mpsc::SyncSender<Job>>);

impl Channel {
    pub fn create() -> (Self, mpsc::Receiver<Job>) {
        let (sender, receiver) = mpsc::sync_channel(CONTROL_QUEUE);
        (Self(Arc::new(sender)), receiver)
    }

    // Runs a request with every project in view, for the daemon's own callers.
    pub async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        self.call_as(Requester::controller(), request).await
    }

    // Runs a request for a caller, whose names resolve in what it sees.
    pub async fn call_as<R: Request>(&self, requester: Requester, request: R) -> Result<R::Reply> {
        let response = enqueue(&self.0, requester, request)?;
        response
            .await
            .map_err(|error| stopped().with_source(error))?
    }

    // Enqueues without waiting for the reply, for callers that cannot block, such as `Drop`.
    pub fn send<R: Request>(&self, request: R) -> Result<()> {
        enqueue(&self.0, Requester::controller(), request).map(drop)
    }

    pub fn execution(&self, commits: Arc<Commits>) -> ExecutionHandle {
        ExecutionHandle {
            sender: Arc::downgrade(&self.0),
            commits,
        }
    }
}

// The cluster's handle on the actor: it does not keep the actor alive.
#[derive(Clone)]
pub struct ExecutionHandle {
    sender: Weak<mpsc::SyncSender<Job>>,

    pub commits: Arc<Commits>,
}

impl ExecutionHandle {
    pub async fn call<R: Request>(&self, request: R) -> Result<R::Reply> {
        let response = {
            let sender = self.sender.upgrade().ok_or_else(stopped)?;
            enqueue(&sender, Requester::controller(), request)?
        };
        response
            .await
            .map_err(|error| stopped().with_source(error))?
    }
}

fn enqueue<R: Request>(
    sender: &mpsc::SyncSender<Job>,
    requester: Requester,
    request: R,
) -> Result<oneshot::Receiver<Result<R::Reply>>> {
    let (reply, response): (Reply<R::Reply>, _) = oneshot::channel();
    sender
        .try_send(request::job(requester, request, reply))
        .map_err(|error| match error {
            TrySendError::Full(_) => Error::busy("the control queue is full"),
            TrySendError::Disconnected(_) => Error::busy("the controller has stopped"),
        })?;
    Ok(response)
}

fn stopped() -> Error {
    Error::busy("controller stopped before responding; mutation outcome may be uncertain")
}
