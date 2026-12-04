pub mod boot;
mod error;
pub mod files;
mod server;
pub mod transport;

use std::sync::{Mutex, MutexGuard, PoisonError};

pub use capsid_protocol::read_bounded;
pub use error::{Error, MAX_DIAGNOSTIC_CHARS, Result, diagnostic};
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
