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

pub use error::{Error, Result, diagnostic};
pub use server::{ACCEPT_POLL, Server};

fn is_canonical_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value)
        .is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == value)
}

pub fn canonical_id(value: &str) -> Result<()> {
    if is_canonical_id(value) {
        Ok(())
    } else {
        Err(Error::Invalid("identity must be a canonical nonzero UUID"))
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_canonical_ids_reject_aliases_and_nil() {
        let id = uuid::Uuid::new_v4().to_string();
        assert!(is_canonical_id(&id));
        assert!(!is_canonical_id(&id.replace('-', "")));
        assert!(!is_canonical_id(&id.to_uppercase()));
        assert!(!is_canonical_id(&uuid::Uuid::nil().to_string()));
    }
}
