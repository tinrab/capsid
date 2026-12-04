use std::time::Duration;

use capsid_host::ServiceTask;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

// One worker-side loop that polls the controller for the current session.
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
    pub(crate) fn start(name: &'static str, interval: Duration, work: impl SessionWork<S>) -> Self {
        let (session, current) = watch::channel(None);
        let task = ServiceTask::spawn(name, move |stop| run(work, current, interval, stop));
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

    pub(crate) async fn shutdown(self) -> Result<()> {
        self.task.shutdown().await
    }
}

enum Wake {
    Stopped,
    Changed,
    Ready,
}

async fn run<S: Copy + Send + Sync, W: SessionWork<S>>(
    mut work: W,
    mut current: watch::Receiver<Option<S>>,
    interval: Duration,
    stop: CancellationToken,
) -> Result<()> {
    loop {
        let selected = *current.borrow_and_update();
        if let Some(session) = selected {
            let wake = tokio::select! {
                () = stop.cancelled() => Wake::Stopped,
                _ = current.changed() => Wake::Changed,
                () = work.poll(session) => Wake::Ready,
            };
            match wake {
                Wake::Stopped => break,
                Wake::Changed => {
                    work.reset().await;
                    continue;
                }
                Wake::Ready => {}
            }
        }

        let wake = tokio::select! {
            () = stop.cancelled() => Wake::Stopped,
            _ = current.changed() => Wake::Changed,
            () = tokio::time::sleep(interval) => Wake::Ready,
        };
        match wake {
            Wake::Stopped => break,
            Wake::Changed => work.reset().await,
            Wake::Ready => {}
        }
    }

    work.reset().await;
    Ok(())
}
