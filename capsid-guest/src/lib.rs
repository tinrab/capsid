pub mod boot;
mod error;
pub mod files;
pub mod process;
mod server;
pub mod transport;

use std::{
    sync::{Mutex, MutexGuard, PoisonError},
    thread,
    time::{Duration, Instant},
};

pub use error::{Error, Result, bounded, diagnostic};
pub use server::{ACCEPT_POLL, Server};

// A poisoned lock means a holder panicked; the guarded state is plain data that
// every holder leaves consistent, so later holders continue with it.
pub fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// Polls until `probe` returns a value or `timeout` passes; None means the time ran out.
pub fn poll_until<T>(
    timeout: Duration,
    interval: Duration,
    mut probe: impl FnMut() -> Result<Option<T>>,
) -> Result<Option<T>> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = probe()? {
            return Ok(Some(value));
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }

        thread::sleep(interval.min(remaining));
    }
}
