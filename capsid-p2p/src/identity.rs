use std::{
    fs::File,
    io::Write,
    path::{Path, PathBuf},
};

use capsid_core::{
    files,
    lock_file::{FileLock, try_lock_file},
};
use libp2p::{
    PeerId,
    identity::{Keypair, PublicKey},
};
use rustix::fs::{CWD, Mode, OFlags, openat};
use serde::{Deserialize, Serialize};
use zeroize::{Zeroize, Zeroizing};

use crate::{Error, IDENTITY_VERSION, Result};

const FILE_NAME: &str = "identity.json";

const LOCK_NAME: &str = "peer.lock";

const MAX_FILE_BYTES: u64 = 8192;

pub struct Identity {
    pub(crate) key: Keypair,
}

pub struct IdentityStore {
    directory: PathBuf,

    _lock: FileLock,
}

impl IdentityStore {
    pub fn open(directory: &Path) -> Result<Self> {
        open_directory(directory)?;
        let lock = try_lock_file(&directory.join(LOCK_NAME))?
            .ok_or_else(|| Error::busy("another process uses this peer identity"))?;
        Ok(Self {
            directory: directory.to_owned(),
            _lock: lock,
        })
    }

    pub fn replace(&mut self, expected: PeerId, replacement: &Identity) -> Result<()> {
        let current = Identity::load(&self.directory)?.peer_id();
        if current == replacement.peer_id() {
            return Ok(File::open(&self.directory)?.sync_all()?);
        }

        if current != expected {
            return Err(Error::conflict(
                "retained peer key differs from the expected identity",
            ));
        }

        let encoded = replacement.encode()?;
        Ok(files::atomic_write(
            &self.directory.join(FILE_NAME),
            |file| file.write_all(&encoded),
        )?)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    schema_version: u32,

    peer: PeerId,

    #[serde(with = "capsid_core::encoding")]
    secret: Vec<u8>,
}

impl Identity {
    pub fn generate() -> Self {
        Self {
            key: Keypair::generate_ed25519(),
        }
    }

    pub fn create(directory: &Path) -> Result<Self> {
        let identity = Self::generate();
        identity.persist_new(directory)?;
        Ok(identity)
    }

    pub fn persist_new(&self, directory: &Path) -> Result<()> {
        files::private_directory(directory)?;
        let directory = open_directory(directory)?;
        let encoded = self.encode()?;
        // An identity that exists stays: only `IdentityStore` replaces one.
        let mut file = File::from(openat(
            &directory,
            FILE_NAME,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?);
        file.write_all(&encoded)?;
        file.sync_all()?;
        Ok(directory.sync_all()?)
    }

    // Wipes the secret from the record and returns an encoding that wipes itself.
    fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        let mut record = Record {
            schema_version: IDENTITY_VERSION,
            peer: self.peer_id(),
            secret: self.key.to_protobuf_encoding()?,
        };
        let encoded = serde_json::to_vec(&record);
        record.secret.zeroize();
        Ok(Zeroizing::new(encoded?))
    }

    pub fn load(directory: &Path) -> Result<Self> {
        let encoded =
            files::read_private_at(open_directory(directory)?, FILE_NAME, MAX_FILE_BYTES)?;
        let record: Record = serde_json::from_slice(&encoded)
            .map_err(|error| Error::corrupt("invalid peer identity").with_source(error))?;
        let secret = Zeroizing::new(record.secret);
        let key = Keypair::from_protobuf_encoding(&secret)
            .map_err(|error| Error::corrupt("invalid peer key").with_source(error))?;
        if record.schema_version != IDENTITY_VERSION || key.public().to_peer_id() != record.peer {
            return Err(Error::corrupt("unsupported or inconsistent peer identity"));
        }
        Ok(Self { key })
    }

    pub fn peer_id(&self) -> PeerId {
        self.key.public().to_peer_id()
    }

    pub fn public_key(&self) -> Vec<u8> {
        self.key.public().encode_protobuf()
    }

    pub fn sign(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        Ok(self.key.sign(bytes)?)
    }

    pub fn verify(peer: PeerId, public_key: &[u8], bytes: &[u8], signature: &[u8]) -> Result<()> {
        if public_key.len() > 256 || signature.len() > 256 {
            return Err(Error::invalid("peer proof exceeds limit"));
        }

        let key = PublicKey::try_decode_protobuf(public_key)
            .map_err(|error| Error::invalid("invalid public peer key").with_source(error))?;
        if key.to_peer_id() != peer || !key.verify(bytes, signature) {
            return Err(Error::unauthenticated(
                "peer binding possession proof failed",
            ));
        }
        Ok(())
    }
}

fn open_directory(path: &Path) -> Result<File> {
    let directory = files::directory_at(CWD, path)?;
    files::require_private(&directory)?;
    Ok(File::from(directory))
}

#[cfg(test)]
mod tests {
    use std::{fs, io, os::unix::fs::PermissionsExt};

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_identity_survives_restart_without_recreation() -> Result {
        let temporary = tempfile::tempdir()?;
        let directory = temporary.path().join("peer");
        let peer = Identity::create(&directory)?.peer_id();
        assert_eq!(Identity::load(&directory)?.peer_id(), peer);
        assert_eq!(
            Identity::create(&directory)
                .err()
                .and_then(|error| match error {
                    Error::Io(error) => Some(error.kind()),
                    _ => None,
                }),
            Some(io::ErrorKind::AlreadyExists)
        );
        fs::remove_file(directory.join("identity.json"))?;
        assert_eq!(
            Identity::load(&directory)
                .err()
                .and_then(|error| match error {
                    Error::Io(error) => Some(error.kind()),
                    _ => None,
                }),
            Some(io::ErrorKind::NotFound)
        );
        Ok(())
    }

    #[test]
    fn test_identity_rejects_public_key_file_and_inconsistent_id() -> Result {
        let temporary = tempfile::tempdir()?;
        let directory = temporary.path().join("peer");
        Identity::create(&directory)?;
        let path = directory.join("identity.json");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        assert!(Identity::load(&directory).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
        let mut record: Record = serde_json::from_slice(&fs::read(&path)?)?;
        record.peer = Keypair::generate_ed25519().public().to_peer_id();
        fs::write(&path, serde_json::to_vec(&record)?)?;
        assert!(Identity::load(&directory).is_err());
        Ok(())
    }

    #[test]
    fn test_peer_proof_rejects_a_substituted_identity_or_binding() -> Result {
        let temporary = tempfile::tempdir()?;
        let identity = Identity::create(&temporary.path().join("peer"))?;
        let binding = b"capsid-peer-binding-v1\0cluster/node/worker/request";
        let signature = identity.sign(binding)?;
        Identity::verify(
            identity.peer_id(),
            &identity.public_key(),
            binding,
            &signature,
        )?;
        assert!(
            Identity::verify(
                identity.peer_id(),
                &identity.public_key(),
                b"different-binding",
                &signature
            )
            .is_err()
        );
        let other = Keypair::generate_ed25519().public().to_peer_id();
        assert!(Identity::verify(other, &identity.public_key(), binding, &signature).is_err());
        Ok(())
    }
}
