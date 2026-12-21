mod directory;
mod keyring;
mod launch;
mod ledger;
mod private;
mod random;
mod sealed;
mod sealed_file;
mod shamir;
mod value;

use std::{
    ffi::OsString,
    fmt,
    fs::File,
    io::Write,
    os::{fd::OwnedFd, unix::fs::MetadataExt},
    path::Path,
};

use aws_lc_rs::{
    aead::{AES_256_GCM, Aad, Nonce, RandomizedNonceKey},
    hkdf::{HKDF_SHA256, KeyType, Salt},
    rand,
};
use capsid_core::len_u64;
use rustix::{
    fs::{AtFlags, Mode, OFlags, linkat, open, openat, unlinkat},
    process,
};
use uuid::Uuid;
use zeroize::Zeroizing;

pub use capsid_protocol::secrets::MAX_SECRET_BYTES;
pub use directory::{KeyDirectory, MEMORY};
pub use keyring::Keyring;
pub use launch::LaunchEnvironment;
pub use ledger::{ENTRY_OVERHEAD, LedgerCipher, SNAPSHOT_IV_BYTES};
pub use private::{read_private, read_private_at};
pub use random::{random_bytes, random_hex};
pub use sealed::{SealedReader, SealedWriter, StreamBinding};
pub use sealed_file::{
    FileBinding, PIECE_BYTES, PREFIX_LEN, SealedFile, header_bytes, open_file, seal_file,
    sealed_length,
};
pub use shamir::{MAX_SHARE_TEXT, Share, combine, split};
pub use value::Value;

use crate::error::{Error, Result};

const HEADER: &[u8; 8] = b"CAPSIDK1";
const NONCE_BYTES: usize = 12;
pub(crate) const TAG_BYTES: usize = 16;

// What `SealingKey::seal` adds to its plaintext.
pub(crate) const ENVELOPE_OVERHEAD: usize = HEADER.len() + NONCE_BYTES + TAG_BYTES;
pub(crate) const KEY_BYTES: usize = 32;

// The key of dm-crypt's AES-XTS with AES-256: two keys of 256 bits.
pub const VOLUME_CIPHER_BYTES: usize = 64;

// What sets a volume's cipher key apart from other keys that HKDF could
// expand from the same data key.
const VOLUME_CIPHER_INFO: &[u8] = b"capsid volume aes-xts-plain64";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Root = 1,
    Term = 2,
    ProjectKey = 3,
    Value = 4,
    IdentityKey = 5,
    Credential = 6,
    SnapshotKey = 7,
    SnapshotChunk = 8,
    FileHeader = 9,
    CheckpointKey = 10,
    AcmeAccount = 11,
    TlsKey = 12,
    KmsKey = 13,
    CaKey = 14,
    FilePiece = 15,
    SshHostKey = 16,
    OidcClientSecret = 17,
    SignInSshKey = 18,
    BgpPassword = 19,
    VolumeKey = 20,
    LedgerKey = 21,
}

// What a sealed envelope is for, bound into its authentication: an envelope
// opens only for the purpose, cluster, and identities it was sealed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Context {
    purpose: Purpose,
    authority: Uuid,
    project: Uuid,
    secret: Uuid,
    numbers: [u64; 2],
}

impl Context {
    // The root key, sealed by a seal file.
    pub fn root(authority: Uuid) -> Result<Self> {
        Self::create(Purpose::Root, authority, Uuid::nil(), Uuid::nil(), [0, 0])
    }

    // A keyring term, sealed by the root key.
    pub fn term(authority: Uuid, term: u64) -> Result<Self> {
        nonzero(term)?;
        Self::create(
            Purpose::Term,
            authority,
            Uuid::nil(),
            Uuid::nil(),
            [term, 0],
        )
    }

    // A project's data key of one generation, sealed by a keyring term.
    pub fn project_key(authority: Uuid, project: Uuid, generation: u64, term: u64) -> Result<Self> {
        nonzero(generation)?;
        nonzero(term)?;
        identity(project)?;
        Self::create(
            Purpose::ProjectKey,
            authority,
            project,
            Uuid::nil(),
            [generation, term],
        )
    }

    // A secret's value at one revision, sealed by a project data key.
    pub fn value(
        authority: Uuid,
        project: Uuid,
        secret: Uuid,
        revision: u64,
        generation: u64,
    ) -> Result<Self> {
        nonzero(revision)?;
        nonzero(generation)?;
        identity(project)?;
        identity(secret)?;
        Self::create(
            Purpose::Value,
            authority,
            project,
            secret,
            [revision, generation],
        )
    }

    // The password of a credential issued for one attempt, sealed by a
    // project data key.
    pub fn credential(
        authority: Uuid,
        project: Uuid,
        credential: Uuid,
        generation: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        identity(project)?;
        identity(credential)?;
        Self::create(
            Purpose::Credential,
            authority,
            project,
            credential,
            [generation, 0],
        )
    }

    // A workload identity signing key, sealed by the root key.
    pub fn identity_key(authority: Uuid, key: Uuid) -> Result<Self> {
        identity(key)?;
        Self::create(Purpose::IdentityKey, authority, Uuid::nil(), key, [0, 0])
    }

    // The cluster's ACME account, its key and external binding, sealed by the
    // root key.
    pub fn acme_account(authority: Uuid, account: Uuid) -> Result<Self> {
        identity(account)?;
        Self::create(
            Purpose::AcmeAccount,
            authority,
            Uuid::nil(),
            account,
            [0, 0],
        )
    }

    // The private key of one certificate that edges serve, sealed by the root
    // key.
    pub fn tls_key(authority: Uuid, key: Uuid) -> Result<Self> {
        identity(key)?;
        Self::create(Purpose::TlsKey, authority, Uuid::nil(), key, [0, 0])
    }

    // The SSH gateway's host key, which every controller presents, sealed by
    // the root key.
    pub fn ssh_host_key(authority: Uuid, key: Uuid) -> Result<Self> {
        identity(key)?;
        Self::create(Purpose::SshHostKey, authority, Uuid::nil(), key, [0, 0])
    }

    // An OpenID Connect provider's client secret, sealed by the root key.
    pub fn oidc_client_secret(authority: Uuid, provider: Uuid) -> Result<Self> {
        identity(provider)?;
        Self::create(
            Purpose::OidcClientSecret,
            authority,
            Uuid::nil(),
            provider,
            [0, 0],
        )
    }

    // The password of a shared address's BGP sessions, sealed by the root key.
    pub fn bgp_password(authority: Uuid, address: Uuid) -> Result<Self> {
        identity(address)?;
        Self::create(
            Purpose::BgpPassword,
            authority,
            Uuid::nil(),
            address,
            [0, 0],
        )
    }

    // The key that signs SSH certificates for sessions, sealed by the root
    // key.
    pub fn sign_in_ssh_key(authority: Uuid, key: Uuid) -> Result<Self> {
        identity(key)?;
        Self::create(Purpose::SignInSshKey, authority, Uuid::nil(), key, [0, 0])
    }

    // One version of a project's KMS key, sealed by the project's data key of
    // `generation`.
    pub fn kms_key(
        authority: Uuid,
        project: Uuid,
        key: Uuid,
        version: u64,
        generation: u64,
    ) -> Result<Self> {
        nonzero(version)?;
        nonzero(generation)?;
        identity(project)?;
        identity(key)?;
        Self::create(
            Purpose::KmsKey,
            authority,
            project,
            key,
            [version, generation],
        )
    }

    // Root `root` of a project's certificate authority `ca`, sealed by the
    // project's data key of `generation`.
    pub fn ca_key(
        authority: Uuid,
        project: Uuid,
        ca: Uuid,
        root: u64,
        generation: u64,
    ) -> Result<Self> {
        nonzero(root)?;
        nonzero(generation)?;
        identity(project)?;
        identity(ca)?;
        Self::create(Purpose::CaKey, authority, project, ca, [root, generation])
    }

    // The key of one snapshot file's payload, sealed by the root key.
    pub fn snapshot_key(authority: Uuid, snapshot: Uuid) -> Result<Self> {
        identity(snapshot)?;
        Self::create(
            Purpose::SnapshotKey,
            authority,
            Uuid::nil(),
            snapshot,
            [0, 0],
        )
    }

    // One chunk of a snapshot file's payload, sealed by its key. The index
    // and the last flag keep chunks from being reordered or cut off.
    pub fn snapshot_chunk(authority: Uuid, snapshot: Uuid, index: u64, last: bool) -> Result<Self> {
        identity(snapshot)?;
        Self::create(
            Purpose::SnapshotChunk,
            authority,
            Uuid::nil(),
            snapshot,
            [index, u64::from(last)],
        )
    }

    // The data key of one checkpoint, sealed by its project's data key of
    // `generation`.
    pub fn checkpoint_key(
        authority: Uuid,
        project: Uuid,
        checkpoint: Uuid,
        generation: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        identity(project)?;
        identity(checkpoint)?;
        Self::create(
            Purpose::CheckpointKey,
            authority,
            project,
            checkpoint,
            [generation, 0],
        )
    }

    // The data key of one volume, sealed by its project's data key of
    // `generation`.
    pub fn volume_key(
        authority: Uuid,
        project: Uuid,
        volume: Uuid,
        generation: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        identity(project)?;
        identity(volume)?;
        Self::create(
            Purpose::VolumeKey,
            authority,
            project,
            volume,
            [generation, 0],
        )
    }

    // The data key of one ledger, sealed by its project's data key of
    // `generation`.
    pub fn ledger_key(
        authority: Uuid,
        project: Uuid,
        ledger: Uuid,
        generation: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        identity(project)?;
        identity(ledger)?;
        Self::create(
            Purpose::LedgerKey,
            authority,
            project,
            ledger,
            [generation, 0],
        )
    }

    // The envelope `index` of the map of a sealed file, the file numbered
    // `file` of the artifact `artifact`, whose plaintext is `length` bytes.
    // The artifact's key is its own, so no cluster is bound.
    pub fn file_header(artifact: Uuid, file: u8, index: u64, length: u64) -> Result<Self> {
        Self::file(Purpose::FileHeader, artifact, file, index, length)
    }

    // Piece `index` of the same sealed file.
    pub fn file_piece(artifact: Uuid, file: u8, index: u64, length: u64) -> Result<Self> {
        Self::file(Purpose::FilePiece, artifact, file, index, length)
    }

    fn file(purpose: Purpose, artifact: Uuid, file: u8, index: u64, length: u64) -> Result<Self> {
        identity(artifact)?;
        // A file of at most 2^64 bytes has fewer than 2^48 pieces, which
        // leaves the top byte for the file's number.
        if index >> 56 != 0 {
            return Err(Error::invalid("a sealed piece index is out of range"));
        }

        Ok(Self {
            purpose,
            authority: Uuid::nil(),
            project: Uuid::nil(),
            secret: artifact,
            numbers: [u64::from(file) << 56 | index, length],
        })
    }

    fn create(
        purpose: Purpose,
        authority: Uuid,
        project: Uuid,
        secret: Uuid,
        numbers: [u64; 2],
    ) -> Result<Self> {
        identity(authority)?;
        Ok(Self {
            purpose,
            authority,
            project,
            secret,
            numbers,
        })
    }

    fn aad(self) -> [u8; 73] {
        let mut aad = [0; 73];
        aad[..8].copy_from_slice(HEADER);
        aad[8] = self.purpose as u8;
        aad[9..25].copy_from_slice(self.authority.as_bytes());
        aad[25..41].copy_from_slice(self.project.as_bytes());
        aad[41..57].copy_from_slice(self.secret.as_bytes());
        aad[57..65].copy_from_slice(&self.numbers[0].to_be_bytes());
        aad[65..].copy_from_slice(&self.numbers[1].to_be_bytes());
        aad
    }
}

fn nonzero(number: u64) -> Result<()> {
    if number == 0 {
        return Err(Error::invalid("invalid secret context"));
    }
    Ok(())
}

fn identity(id: Uuid) -> Result<()> {
    if id.is_nil() {
        return Err(Error::invalid("invalid secret context"));
    }
    Ok(())
}

// An AES-256-GCM key: a seal file's, the root key, a keyring term, or a
// project's data key.
#[derive(Clone)]
pub struct SealingKey(Zeroizing<[u8; KEY_BYTES]>);

impl fmt::Debug for SealingKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SealingKey([redacted])")
    }
}

impl SealingKey {
    pub fn random() -> Result<Self> {
        let mut bytes = Zeroizing::new([0; KEY_BYTES]);
        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        rand::fill(bytes.as_mut()).map_err(|_| Error::internal("key generation failed"))?;
        Ok(Self(bytes))
    }

    // Writes a new random key to `path`, which must not exist, readable only
    // by its owner.
    pub fn generate(path: &Path) -> Result<()> {
        let (directory, name) = key_parent(path)?;
        let temporary = format!(".capsid-seal-key-{}.tmp", Uuid::new_v4());
        let mut file = File::from(openat(
            &directory,
            temporary.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::RUSR | Mode::WUSR,
        )?);
        let result = (|| {
            file.write_all(Self::random()?.expose())?;
            file.sync_all()?;
            linkat(
                &directory,
                temporary.as_str(),
                &directory,
                &name,
                AtFlags::empty(),
            )?;
            unlinkat(&directory, temporary.as_str(), AtFlags::empty())?;
            Ok(File::from(directory.try_clone()?).sync_all()?)
        })();
        if result.is_err() {
            let _ = unlinkat(&directory, temporary.as_str(), AtFlags::empty());
        }
        result
    }

    pub fn load(path: &Path) -> Result<Self> {
        let (directory, name) = key_parent(path)?;
        let bytes = read_private_at(&directory, Path::new(&name), len_u64(KEY_BYTES))?;
        Self::from_bytes(&bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        // no-slop-allow: no-discarded-error -- the slice error says only that the length differs, which the message states
        let bytes: [u8; KEY_BYTES] = bytes
            .try_into()
            .map_err(|_| Error::invalid("a sealing key must be 32 bytes"))?;
        Ok(Self(Zeroizing::new(bytes)))
    }

    // The key's bytes, to seal it under another key, split it into shares,
    // or hand it to a peer controller.
    pub fn expose(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn aead(&self) -> Result<RandomizedNonceKey> {
        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        RandomizedNonceKey::new(&AES_256_GCM, self.0.as_ref())
            .map_err(|_| Error::invalid("invalid sealing key"))
    }

    pub fn seal(&self, context: Context, plaintext: &[u8]) -> Result<Vec<u8>> {
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(Error::invalid("secret exceeds 64 KiB"));
        }

        let mut ciphertext = Zeroizing::new(plaintext.to_vec());
        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        let nonce = self
            .aead()?
            .seal_in_place_append_tag(Aad::from(context.aad()), &mut *ciphertext)
            .map_err(|_| Error::internal("secret encryption failed"))?;
        let mut envelope = Vec::with_capacity(HEADER.len() + NONCE_BYTES + ciphertext.len());
        envelope.extend_from_slice(HEADER);
        envelope.extend_from_slice(nonce.as_ref());
        envelope.extend_from_slice(&ciphertext);
        Ok(envelope)
    }

    pub fn open(&self, context: Context, envelope: &[u8]) -> Result<Value> {
        let overhead = HEADER.len() + NONCE_BYTES + TAG_BYTES;
        if !(overhead..=overhead + MAX_SECRET_BYTES).contains(&envelope.len())
            || &envelope[..HEADER.len()] != HEADER
        {
            return Err(Error::invalid("invalid secret envelope"));
        }

        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        let nonce =
            Nonce::try_assume_unique_for_key(&envelope[HEADER.len()..HEADER.len() + NONCE_BYTES])
                .map_err(|_| Error::invalid("invalid secret envelope"))?;
        let mut plaintext = Zeroizing::new(envelope[HEADER.len() + NONCE_BYTES..].to_vec());
        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        let length = self
            .aead()?
            .open_in_place(nonce, Aad::from(context.aad()), &mut plaintext)
            .map_err(|_| Error::invalid("secret authentication failed"))?
            .len();
        plaintext.truncate(length);
        Ok(Value::new(plaintext))
    }

    // Seals another key under this one.
    pub fn seal_key(&self, context: Context, key: &Self) -> Result<Vec<u8>> {
        self.seal(context, key.expose())
    }

    pub fn open_key(&self, context: Context, envelope: &[u8]) -> Result<Self> {
        Self::from_bytes(self.open(context, envelope)?.expose())
    }

    // The 512-bit key that dm-crypt encrypts a volume with, expanded from
    // this one, the volume's data key, with HKDF-SHA256.
    pub fn volume_cipher_key(&self) -> Result<Zeroizing<[u8; VOLUME_CIPHER_BYTES]>> {
        let mut key = Zeroizing::new([0; VOLUME_CIPHER_BYTES]);
        // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
        Salt::new(HKDF_SHA256, &[])
            .extract(self.0.as_ref())
            .expand(&[VOLUME_CIPHER_INFO], CipherLength)
            .and_then(|okm| okm.fill(key.as_mut()))
            .map_err(|_| Error::internal("volume key expansion failed"))?;
        Ok(key)
    }
}

struct CipherLength;

impl KeyType for CipherLength {
    fn len(&self) -> usize {
        VOLUME_CIPHER_BYTES
    }
}

fn key_parent(path: &Path) -> Result<(OwnedFd, OsString)> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| Error::invalid("a seal file needs an explicit parent directory"))?;
    let name = path
        .file_name()
        .ok_or_else(|| Error::invalid("invalid seal file path"))?
        .to_owned();
    let directory = open(
        parent,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::DIRECTORY | OFlags::NOFOLLOW,
        Mode::empty(),
    )?;
    let metadata = File::from(directory.try_clone()?).metadata()?;
    if metadata.uid() != process::geteuid().as_raw() || metadata.mode() & 0o022 != 0 {
        return Err(Error::invalid("the seal file's directory is not protected"));
    }
    Ok((directory, name))
}

#[cfg(test)]
mod tests;
