use capsid_error::{Error, Result};
use tokio::runtime;

// Runs a future on a current-thread Tokio runtime of its own, for helper
// processes and threads that need async I/O outside the daemon's runtime.
pub(crate) fn block_on<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| Error::internal("tokio runtime failed").with_source(error))?
        .block_on(future)
}
