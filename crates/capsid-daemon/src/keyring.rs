use std::time::Duration;

use capsid_core::{ErrorReport, diagnostic, diagnostic::Repeated, throttle::Every};
use capsid_error::Result;
use capsid_host::secret::{Keyring, SealingKey};
use capsid_model::time::UnixMillis;
use capsid_store::{ControllerStore, NewSeal};

use crate::actor::report;

// How often a sealed controller tries its seal file again.
const UNSEAL_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader moves keys and values sealed under old keys forward.
const REWRAP_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader creates, activates, rotates, and drops workload
// identity keys.
const IDENTITY_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader checks that the keys of the SSH gateway and of the
// egress gateways' authority exist.
const GATEWAY_KEYS_INTERVAL: Duration = Duration::from_secs(1);

// How often the leader rotates the KMS keys whose period has passed.
const KMS_ROTATION_INTERVAL: Duration = Duration::from_secs(60);

pub(crate) struct Sealing {
    attempted: Every,

    rewrapped: Every,

    identity: Every,

    kms: Every,

    gateway_keys: Every,

    reported: Repeated,
}

impl Default for Sealing {
    fn default() -> Self {
        Self {
            attempted: Every::new(UNSEAL_INTERVAL),
            rewrapped: Every::new(REWRAP_INTERVAL),
            identity: Every::new(IDENTITY_INTERVAL),
            kms: Every::new(KMS_ROTATION_INTERVAL),
            gateway_keys: Every::new(GATEWAY_KEYS_INTERVAL),
            reported: Repeated::default(),
        }
    }
}

impl Sealing {
    pub(crate) fn poll(&mut self, store: &mut ControllerStore, keyring: &Keyring, leading: bool) {
        if keyring.is_sealed() {
            if self.attempted.due() {
                let error = unseal(store, keyring, leading)
                    .err()
                    .map(|error| error.report().to_string());
                self.reported.update("keyring", error);
            }
            return;
        }

        if !leading {
            return;
        }

        if self.rewrapped.due() {
            report("keyring rewrap", rewrap(store, keyring));
        }

        if self.identity.due() {
            report("workload identity keys", maintain_identity(store, keyring));
        }

        if self.gateway_keys.due() {
            report("gateway keys", ensure_gateway_keys(store, keyring));
        }

        if self.kms.due() {
            report(
                "KMS key rotation",
                store.rotate_due_kms_keys(keyring, UnixMillis::now()),
            );
        }
    }
}

fn rewrap(store: &mut ControllerStore, keyring: &Keyring) -> Result<u64> {
    Ok(store.rewrap_keyring(&keyring.root()?)?)
}

fn ensure_gateway_keys(store: &mut ControllerStore, keyring: &Keyring) -> Result<bool> {
    let root = keyring.root()?;
    let made = store.ensure_ssh_gateway_keys(&root)?;
    Ok(store.ensure_gateway_authority(&root, UnixMillis::now())? || made)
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
