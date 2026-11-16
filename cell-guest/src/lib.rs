pub mod boot;
mod error;
pub mod files;
mod server;
pub mod transport;

use std::sync::{Mutex, MutexGuard};

pub use cell_protocol::read_bounded;
pub use error::{Error, MAX_DIAGNOSTIC_CHARS, Result, diagnostic};
pub use server::{ACCEPT_POLL, Server};

pub fn is_canonical_id(value: &str) -> bool {
    uuid::Uuid::parse_str(value)
        .is_ok_and(|id| !id.is_nil() && id.hyphenated().to_string() == value)
}

pub fn canonical_id(value: &str) -> Result<()> {
    if is_canonical_id(value) {
        Ok(())
    } else {
        Err(Error::Rejected("identity must be a canonical nonzero UUID"))
    }
}

pub fn lock<'a, T>(mutex: &'a Mutex<T>, name: &'static str) -> Result<MutexGuard<'a, T>> {
    mutex.lock().map_err(|_| Error::Poisoned(name))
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
