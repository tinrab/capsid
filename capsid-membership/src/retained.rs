use std::path::Path;

use capsid_core::IgnoreNotFound;
use capsid_error::Result;
use capsid_identity::private_read;
use serde::{Serialize, de::DeserializeOwned};

// A request with its private key, which stays on disk until it is answered, so
// a retry after a lost reply sends the same one.
pub(crate) fn retained<T: Serialize + DeserializeOwned>(
    path: &Path,
    create: impl FnOnce() -> Result<T>,
) -> Result<T> {
    if let Some(pending) = private_read(path).ignore_not_found()? {
        return Ok(pending);
    }

    let pending = create()?;
    capsid_host::atomic_json(path, &pending)?;
    Ok(pending)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_error::Error;

    use super::*;

    #[test]
    fn test_a_retained_request_is_made_once() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("pending.json");
        assert!(retained::<u32>(&path, || Err(Error::busy("later"))).is_err());
        assert_eq!(retained(&path, || Ok(1_u32))?, 1);
        assert_eq!(retained(&path, || Ok(2_u32))?, 1);
        Ok(())
    }
}
