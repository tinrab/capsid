use std::future;

use capsid_error::{Error, Result};
use capsid_host::ServiceTask;
use capsid_model::cluster::WorkerSession;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

// The session that the worker's calls to the leader name.
pub(crate) fn current_session(
    session: &watch::Receiver<Option<WorkerSession>>,
) -> Result<WorkerSession> {
    (*session.borrow()).ok_or_else(|| Error::busy("the worker has no connection to a controller"))
}

// One worker-side loop that talks to the leader for as long as a session
// lasts. A poll waits for its own next turn, and is dropped where it waits
// when the session ends.
pub(crate) trait SessionWork<S>: Send + 'static {
    fn poll(&mut self, session: S) -> impl Future<Output = ()> + Send;

    // Abandons work that belongs to a previous session.
    fn reset(&mut self) -> impl Future<Output = ()> + Send;
}

pub(crate) struct SessionPoller<S> {
    session: watch::Sender<Option<S>>,

    task: ServiceTask<Error>,
}

impl<S: Copy + PartialEq + Send + Sync + 'static> SessionPoller<S> {
    pub(crate) fn start(name: &'static str, work: impl SessionWork<S>) -> Self {
        let (session, current) = watch::channel(None);
        let task = ServiceTask::spawn(name, move |stop| run(work, current, stop));
        Self { session, task }
    }

    pub(crate) fn update(&self, session: Option<S>) {
        self.session.send_if_modified(|old| {
            let changed = *old != session;
            *old = session;
            changed
        });
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<S>> {
        self.session.subscribe()
    }

    pub(crate) fn check(&self) -> Result<()> {
        Ok(self.task.check()?)
    }

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

async fn run<S: Copy + Send + Sync, W: SessionWork<S>>(
    mut work: W,
    mut current: watch::Receiver<Option<S>>,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        let selected = *current.borrow_and_update();
        let polling = async {
            match selected {
                Some(session) => work.poll(session).await,
                None => future::pending().await,
            }
        };
        tokio::select! {
            () = stop.cancelled() => break,
            changed = current.changed() => {
                if changed.is_err() {
                    break;
                }
                work.reset().await;
            }
            () = polling => {}
        }
    }

    work.reset().await;
    Ok(())
}
