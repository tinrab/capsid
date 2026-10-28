use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use libp2p::{PeerId, identity::Keypair};
use rustix::fs::{Mode, OFlags};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

/// A persistent peer key. Debug output deliberately excludes private material.
pub struct Identity {
    pub(crate) key: Keypair,
}

/// Exclusive access to a private identity directory and its local API lock.
/// Callers must stop other users of the identity before replacing its key.
pub struct IdentityStore {
    directory: PathBuf,
    lock: File,
}

impl IdentityStore {
    /// Lock an existing private directory. Fails while its local peer API runs.
    pub fn open(directory: &Path) -> io::Result<Self> {
        check_directory(directory)?;
        let descriptor = rustix::fs::open(
            directory.join("peer.lock"),
            OFlags::CREATE | OFlags::RDWR | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )?;
        let lock = File::from(descriptor);
        let metadata = lock.metadata()?;
        if !metadata.is_file()
            || metadata.uid() != rustix::process::getuid().as_raw()
            || metadata.mode() & 0o777 != 0o600
            || metadata.nlink() != 1
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer identity lock must be an owned private regular file",
            ));
        }
        rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockExclusive)?;
        Ok(Self {
            directory: directory.to_owned(),
            lock,
        })
    }

    /// Atomically install a supplied key if the retained key matches `expected`.
    /// Repeating an accepted replacement preserves the already installed key.
    pub fn replace(&mut self, expected: PeerId, replacement: &Identity) -> io::Result<()> {
        let current = Identity::load(&self.directory)?.peer_id();
        if current == replacement.peer_id() {
            return File::open(&self.directory)?.sync_all();
        }
        if current != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "retained peer key differs from the expected identity",
            ));
        }
        let mut record = Record {
            version: crate::IDENTITY_VERSION,
            peer: replacement.peer_id(),
            secret: replacement
                .key
                .to_protobuf_encoding()
                .map_err(io::Error::other)?,
        };
        let encoded = serde_json::to_vec(&record);
        zeroize::Zeroize::zeroize(&mut record.secret);
        let encoded = Zeroizing::new(encoded.map_err(io::Error::other)?);
        let temporary = self
            .directory
            .join(format!(".identity-{}.tmp", uuid::Uuid::new_v4()));
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temporary)?;
            file.write_all(&encoded)?;
            file.sync_all()?;
            fs::rename(&temporary, self.directory.join("identity.json"))?;
            File::open(&self.directory)?.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}

impl Drop for IdentityStore {
    fn drop(&mut self) {
        // Release the lock even if a fork temporarily retains the description.
        if let Err(error) = rustix::fs::flock(&self.lock, rustix::fs::FlockOperation::Unlock) {
            eprintln!("peer identity lock release: {error}");
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u32,
    peer: PeerId,
    secret: Vec<u8>,
}

impl Identity {
    /// Generate a private identity in memory, without creating retained state.
    pub fn generate() -> Self {
        Self {
            key: Keypair::generate_ed25519(),
        }
    }

    /// Explicitly initialize a new private identity directory. Never overwrites a key.
    ///
    /// This synchronous operation belongs at application startup, outside the swarm.
    pub fn create(directory: &Path) -> io::Result<Self> {
        let identity = Self::generate();
        identity.persist_new(directory)?;
        Ok(identity)
    }

    /// Persist this identity only if no retained key exists. Never replaces a key.
    pub fn persist_new(&self, directory: &Path) -> io::Result<()> {
        match DirBuilder::new().mode(0o700).create(directory) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        check_directory(directory)?;
        let mut record = Record {
            version: crate::IDENTITY_VERSION,
            peer: self.peer_id(),
            secret: self.key.to_protobuf_encoding().map_err(io::Error::other)?,
        };
        let encoded = serde_json::to_vec(&record);
        zeroize::Zeroize::zeroize(&mut record.secret);
        let encoded = Zeroizing::new(encoded.map_err(io::Error::other)?);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("identity.json"))?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        File::open(directory)?.sync_all()?;
        Ok(())
    }

    /// Load an established identity, rejecting missing keys, unsafe permissions, or corruption.
    pub fn load(directory: &Path) -> io::Result<Self> {
        check_directory(directory)?;
        let fd = rustix::fs::open(
            directory.join("identity.json"),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )?;
        let file = File::from(fd);
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || metadata.permissions().mode() & 0o777 != 0o600
            || metadata.uid() != rustix::process::getuid().as_raw()
            || metadata.len() > 8192
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer identity must be an owned regular file with mode 0600 and at most 8192 bytes",
            ));
        }
        let mut encoded = Zeroizing::new(Vec::new());
        file.take(8193).read_to_end(&mut encoded)?;
        let record: Record = serde_json::from_slice(&encoded)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid peer identity"))?;
        let secret = Zeroizing::new(record.secret);
        let key = Keypair::from_protobuf_encoding(&secret)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid peer key"))?;
        if record.version != crate::IDENTITY_VERSION || key.public().to_peer_id() != record.peer {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported or inconsistent peer identity",
            ));
        }
        Ok(Self { key })
    }

    /// Stable public identity derived from the private key.
    pub fn peer_id(&self) -> PeerId {
        self.key.public().to_peer_id()
    }

    /// Public key bytes for an authenticated binding operation. Contains no private material.
    pub fn public_key(&self) -> Vec<u8> {
        self.key.public().encode_protobuf()
    }

    /// Sign caller-defined, domain-separated binding bytes with the persistent peer key.
    pub fn sign(&self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        self.key.sign(bytes).map_err(io::Error::other)
    }

    /// Verify possession of an expected peer identity for a caller-defined signed binding.
    pub fn verify(
        peer: PeerId,
        public_key: &[u8],
        bytes: &[u8],
        signature: &[u8],
    ) -> io::Result<()> {
        if public_key.len() > 256 || signature.len() > 256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "peer proof exceeds limit",
            ));
        }
        let key = libp2p::identity::PublicKey::try_decode_protobuf(public_key).map_err(|_| {
            io::Error::new(io::ErrorKind::PermissionDenied, "invalid public peer key")
        })?;
        if key.to_peer_id() != peer || !key.verify(bytes, signature) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer binding possession proof failed",
            ));
        }
        Ok(())
    }
}

fn check_directory(directory: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(directory)?;
    if !metadata.is_dir()
        || metadata.permissions().mode() & 0o077 != 0
        || metadata.uid() != rustix::process::getuid().as_raw()
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "peer identity directory must be private and owned by this user",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_identity_survives_restart_without_recreation() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let directory = temporary.path().join("peer");
        let peer = Identity::create(&directory)?.peer_id();
        assert_eq!(Identity::load(&directory)?.peer_id(), peer);
        assert_eq!(
            Identity::create(&directory).err().map(|error| error.kind()),
            Some(io::ErrorKind::AlreadyExists)
        );
        fs::remove_file(directory.join("identity.json"))?;
        assert_eq!(
            Identity::load(&directory).err().map(|error| error.kind()),
            Some(io::ErrorKind::NotFound)
        );
        Ok(())
    }

    #[test]
    fn test_identity_rejects_public_key_file_and_inconsistent_id() -> io::Result<()> {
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
    fn test_peer_proof_rejects_a_substituted_identity_or_binding() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let identity = Identity::create(&temporary.path().join("peer"))?;
        let binding = b"cell-peer-binding-v1\0cluster/node/worker/request";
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
