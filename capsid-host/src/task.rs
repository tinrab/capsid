use tokio::task::{JoinError, JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

pub struct ServiceTask<E> {
    name: &'static str,
    stop: CancellationToken,
    task: JoinHandle<Result<(), E>>,
}

impl<E: From<JoinError> + Send + 'static> ServiceTask<E> {
    pub fn spawn<F>(name: &'static str, run: impl FnOnce(CancellationToken) -> F) -> Self
    where
        F: Future<Output = Result<(), E>> + Send + 'static,
    {
        let stop = CancellationToken::new();
        let task = tokio::spawn(run(stop.clone()));
        Self { name, stop, task }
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
