use capsid_error::Result;
use tokio::{
    runtime::{Handle, RuntimeFlavor},
    task::spawn_blocking,
};

// Runs work that reads, writes, or syncs files off the async threads. A runtime
// of one thread, which only a simulation has, runs it in place, so that a seed
// always plays the same schedule.
pub async fn offload<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Result<T> {
    if Handle::current().runtime_flavor() == RuntimeFlavor::CurrentThread {
        return Ok(work());
    }
    Ok(spawn_blocking(work).await?)
}
