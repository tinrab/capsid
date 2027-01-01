use std::{
    fs::{self, File},
    io::BufWriter,
};

use capsid_authority::{Authority, snapshot_id, write_snapshot};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Keyring, SealingKey},
};
use capsid_identity::Identity;
use capsid_model::{
    release::RELEASE,
    snapshot::{SNAPSHOT_FORMAT, SnapshotHeader},
    time::UnixMillis,
    versions,
};
use capsid_store::ControllerStore;

// What the leader needs to write a snapshot, which takes too long for the
// control actor.
pub struct SnapshotSource {
    root: SealingKey,

    root_seal: Vec<u8>,

    identity: Identity,

    encoded: Vec<u8>,

    authority: Authority,
}

impl SnapshotSource {
    pub fn create(root: &StateRoot, store: &ControllerStore, keyring: &Keyring) -> Result<Self> {
        let key = keyring.root().map_err(|error| {
            Error::conflict("unseal the keyring before saving a snapshot").with_source(error)
        })?;
        let identity = Identity::load_if_present(root)?.ok_or_else(|| {
            Error::conflict(
                "a snapshot is of a cluster's controllers; run `capsid cluster init` first",
            )
        })?;
        Ok(Self {
            root: key,
            root_seal: store.file_seal_envelope()?.unwrap_or_default(),
            identity,
            encoded: fs::read(root.cluster().identity())?,
            authority: store.authority(),
        })
    }

    pub fn write(self, file: &mut File) -> Result<SnapshotHeader> {
        let mut backup = self.authority.backup()?;
        let header = SnapshotHeader {
            format: SNAPSHOT_FORMAT,
            release: RELEASE.to_owned(),
            id: snapshot_id(),
            cluster: self.identity.info.id,
            authority: backup.epoch,
            era: backup.era,
            controller: self.identity.node,
            member: backup.member,
            index: backup.index,
            schema: versions::STORE_SCHEMA,
            created_at: UnixMillis::now(),
            data_key: Vec::new(),
            root_seal: self.root_seal,
        };
        let mut out = BufWriter::new(file);
        Ok(write_snapshot(
            &mut out,
            header,
            &self.root,
            &self.encoded,
            &mut backup.file,
        )?)
    }
}
