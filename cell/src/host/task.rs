use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::error::{Error, Result};

// A poisoned lock means a holder panicked; the guarded state is plain data that
// every holder leaves consistent, so later holders continue with it.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(crate) struct ServiceTask {
    name: &'static str,
    stop: CancellationToken,
    task: JoinHandle<Result<()>>,
}

impl ServiceTask {
    pub(crate) fn spawn<F>(name: &'static str, run: impl FnOnce(CancellationToken) -> F) -> Self
    where
        F: Future<Output = Result<()>> + Send + 'static,
    {
        let stop = CancellationToken::new();
        let task = tokio::spawn(run(stop.clone()));
        Self { name, stop, task }
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.task.is_finished() {
            return Err(Error::internal(format!("{} stopped", self.name)));
        }
        Ok(())
    }

    pub(crate) async fn shutdown(mut self) -> Result<()> {
        self.stop.cancel();
        (&mut self.task).await?
    }
}

impl Drop for ServiceTask {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}
