use std::time::{Duration, Instant};

use capsid_error::Result;
use capsid_host::{
    diagnostic,
    secret::{Keyring, SealingKey},
};
use capsid_model::time::UnixMillis;
use capsid_protocol::ErrorReport;
use capsid_store::{ControllerStore, NewSeal};

use crate::actor::{due, report};

// How often a sealed controller tries its seal file again.
const UNSEAL_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader moves keys and values sealed under old keys forward.
const REWRAP_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader creates, activates, rotates, and drops workload
// identity keys.
const IDENTITY_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(crate) struct Sealing {
    attempted: Option<Instant>,
    rewrapped: Option<Instant>,
    identity: Option<Instant>,
    reported: Option<String>,
}

impl Sealing {
    pub(crate) fn poll(&mut self, store: &mut ControllerStore, keyring: &Keyring, leading: bool) {
        if keyring.is_sealed() {
            if due(&mut self.attempted, UNSEAL_INTERVAL) {
                let error = unseal(store, keyring, leading)
                    .err()
                    .map(|error| error.report().to_string());
                if error.is_some() && error != self.reported {
                    diagnostic::error!("keyring: {}", error.as_deref().unwrap_or_default());
                }

                self.reported = error;
            }
            return;
        }

        if leading && due(&mut self.rewrapped, REWRAP_INTERVAL) {
            report("keyring rewrap", rewrap(store, keyring));
        }

        if leading && due(&mut self.identity, IDENTITY_INTERVAL) {
            report("workload identity keys", maintain_identity(store, keyring));
        }
    }
}

fn rewrap(store: &mut ControllerStore, keyring: &Keyring) -> Result<u64> {
    Ok(store.rewrap_keyring(&keyring.root()?)?)
}

fn maintain_identity(store: &mut ControllerStore, keyring: &Keyring) -> Result<bool> {
    Ok(store.maintain_identity(&keyring.root()?, UnixMillis::now())?)
}

// Opens the keyring with the seal file, or creates it when this controller
// leads a cluster that has none.
pub(crate) fn unseal(store: &mut ControllerStore, keyring: &Keyring, leading: bool) -> Result<()> {
    let initialized = store.keyring_initialized()?;
    keyring.set_missing(!initialized);
    let Some(file) = keyring.seal_file() else {
        return Ok(());
    };
    if initialized {
        if let Some(root) = store.open_file_seal(&file)? {
            keyring.unseal(root);
            diagnostic::info!("unsealed the keyring with the seal file");
        }
        return Ok(());
    }

    if leading {
        let root = SealingKey::random()?;
        store.create_keyring(&root, &NewSeal::File(&file), UnixMillis::now())?;
        keyring.unseal(root);
        diagnostic::info!("created the keyring, sealed by the seal file");
    }
    Ok(())
}
