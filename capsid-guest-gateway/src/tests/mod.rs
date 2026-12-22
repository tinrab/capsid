mod brokers;
mod buckets;
mod ca;
mod checkpoints;
mod children;
mod events;
mod identity;
mod kms;
mod ledgers;
mod secrets;

use std::time::Duration;

use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, secret::Keyring};
use capsid_model::{AttemptId, Instance, InstanceId, NodeId, time::UnixMillis};
use capsid_store::{
    ControllerStore, NewInstance,
    testing::{keyring, node, store},
};
use tempfile::TempDir;
use tokio::time::Instant;

use super::*;
use crate::authority::decide_waiting;

// A controller's store and one guest of its worker, whose calls it decides.
struct World {
    _directory: TempDir,

    root: StateRoot,

    store: ControllerStore,

    keyring: Keyring,

    guest: Instance,

    // The script that the guest, a script host, acts for.
    script: Option<String>,
}

impl World {
    // `prepare` makes what the guest uses, and answers how to create it.
    fn create(
        prepare: impl FnOnce(&mut ControllerStore, &Keyring) -> Result<NewInstance<'static>>,
    ) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let mut store = store()?;
        let keyring = keyring(&mut store)?;
        let new = prepare(&mut store, &keyring)?;
        let guest = store.create_instance(new)?.instance;
        Ok(Self {
            root: StateRoot::new(directory.path()),
            _directory: directory,
            store,
            keyring,
            guest,
            script: None,
        })
    }

    fn execute(&mut self, operation: GuestOperation) -> capsid_error::Result<GuestReply> {
        let call = GuestCall {
            instance: self.guest.id,
            attempt: self.guest.attempt,
            script: self.script.clone(),
            operation,
        };
        execute(
            &self.root,
            &mut self.store,
            &self.keyring,
            node(),
            &call,
            UnixMillis::now(),
        )
    }

    fn refusal(&mut self, operation: GuestOperation) -> Result<Category> {
        match self.execute(operation) {
            Ok(_) => Err("the call succeeded".into()),
            Err(error) => Ok(error.category()),
        }
    }
}
