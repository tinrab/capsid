use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

pub struct ServiceTask<E> {
    name: &'static str,

    stop: CancellationToken,

    finished: CancellationToken,

    task: JoinHandle<Result<(), E>>,
}

impl<E: From<JoinError> + Send + 'static> ServiceTask<E> {
    pub fn spawn<F>(name: &'static str, run: impl FnOnce(CancellationToken) -> F) -> Self
    where
        F: Future<Output = Result<(), E>> + Send + 'static,
    {
        let stop = CancellationToken::new();
        let finished = CancellationToken::new();
        let done = finished.clone().drop_guard();
        let running = run(stop.clone());
        let task = tokio::spawn(async move {
            let _done = done;
            running.await
        });
        Self {
            name,
            stop,
            finished,
            task,
        }
    }

    // Cancelled once the task has ended, for whatever reason.
    pub fn finished(&self) -> CancellationToken {
        self.finished.clone()
    }

    pub fn check(&self) -> Result<()> {
        if self.task.is_finished() {
            return Err(Error::internal(format!("{} stopped", self.name)));
        }
        Ok(())
    }

    pub async fn shutdown(mut self) -> Result<(), E> {
        self.stop.cancel();
        (&mut self.task).await?
    }
}

impl<E> Drop for ServiceTask<E> {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}
