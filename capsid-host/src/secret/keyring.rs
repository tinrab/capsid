use std::sync::{Arc, Mutex};

use capsid_core::sync::lock;

use crate::{
    error::{Error, Result},
    secret::{SealingKey, Share},
};

// The controller's root key, once a seal or a peer opened it, with the seal
// file it was configured with. Every user of a secret shares one handle; it
// starts sealed.
#[derive(Clone, Default)]
pub struct Keyring(Arc<Mutex<State>>);

#[derive(Default)]
struct State {
    root: Option<SealingKey>,

    file: Option<SealingKey>,

    shares: Vec<Share>,

    missing: bool,
}

impl Keyring {
    pub fn unsealed(root: SealingKey) -> Self {
        let keyring = Self::default();
        keyring.unseal(root);
        keyring
    }

    pub fn configure_seal_file(&self, file: Option<SealingKey>) {
        lock(&self.0).file = file;
    }

    pub fn seal_file(&self) -> Option<SealingKey> {
        lock(&self.0).file.clone()
    }

    // Records whether the cluster has no keyring yet, which a sealed
    // keyring's errors then say.
    pub fn set_missing(&self, missing: bool) {
        lock(&self.0).missing = missing;
    }

    pub fn root(&self) -> Result<SealingKey> {
        let state = lock(&self.0);
        if let Some(root) = &state.root {
            return Ok(root.clone());
        }

        Err(Error::busy(if state.missing {
            "the cluster has no keyring; start a controller with --seal-file or run `capsid keyring init`"
        } else {
            "the keyring is sealed; see `capsid keyring`"
        }))
    }

    pub fn is_sealed(&self) -> bool {
        lock(&self.0).root.is_none()
    }

    pub fn unseal(&self, root: SealingKey) {
        let mut state = lock(&self.0);
        state.root = Some(root);
        state.shares.clear();
        state.missing = false;
    }

    // Keeps a Shamir share until enough arrive, replacing an earlier one with
    // the same index, and returns every share held.
    pub fn add_share(&self, share: Share) -> Vec<Share> {
        let mut state = lock(&self.0);
        state.shares.retain(|held| held.index() != share.index());
        state.shares.push(share);
        state.shares.clone()
    }

    pub fn shares_held(&self) -> usize {
        lock(&self.0).shares.len()
    }

    pub fn clear_shares(&self) {
        lock(&self.0).shares.clear();
    }
}
