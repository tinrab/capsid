mod directory;
mod keyring;
mod launch;
mod ledger;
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
use capsid_model::{
    AuthorityEpoch, AuthorityId, CheckpointId, ClusterId, CredentialId, KmsKeyId, LedgerId, OidcId,
    ProjectId, SecretId, SharedAddressId, VolumeKeyId,
};
use rustix::{
    fs::{AtFlags, Mode, OFlags, linkat, open, openat, unlinkat},
    process,
};
use uuid::Uuid;
use zeroize::{Zeroize as _, Zeroizing};

pub use capsid_core::files::{read_private, read_private_at};
pub use capsid_protocol::secrets::MAX_SECRET_BYTES;
pub use directory::{KeyDirectory, MEMORY};
pub use keyring::Keyring;
pub use launch::LaunchEnvironment;
pub use ledger::{ENTRY_OVERHEAD, LedgerCipher, SNAPSHOT_IV_BYTES};
pub use random::{random_bytes, random_hex};
pub use sealed::{SealedReader, SealedWriter, StreamBinding};
pub use sealed_file::{
    Block, Earlier, FileBinding, PIECE_BYTES, PREFIX_LEN, SealedFile, SealedHeader, header_bytes,
    open_file, seal_file, sealed_digest, sealed_length, share_pieces, verify_sealed,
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
const VOLUME_CIPHER_BYTES: usize = 64;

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
    FileRoot = 9,
    CheckpointKey = 10,
    AcmeAccount = 11,
    TlsKey = 12,
    KmsKey = 13,
    CaKey = 14,
    SshHostKey = 16,
    OidcClientSecret = 17,
    SignInSshKey = 18,
    BgpPassword = 19,
    VolumeKey = 20,
    LedgerKey = 21,
    ClusterCaKey = 22,
    FileLink = 23,
    GatewayAuthorityKey = 24,
    OffsiteKey = 25,
    OffsiteCredentials = 26,
}

// What a sealed envelope is for, bound into its authentication: an envelope
// opens only for the purpose, cluster, and identities it was sealed for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Context {
    purpose: Purpose,

    authority: AuthorityEpoch,

    project: Uuid,

    secret: Uuid,

    numbers: [u64; 2],
}

impl Context {
    // The root key, sealed by a seal file.
    pub fn root(authority: AuthorityEpoch) -> Result<Self> {
        Self::create(Purpose::Root, authority, None, None, [0, 0])
    }

    // A keyring term, sealed by the root key.
    pub fn term(authority: AuthorityEpoch, term: u64) -> Result<Self> {
        nonzero(term)?;
        Self::create(Purpose::Term, authority, None, None, [term, 0])
    }

    // A project's data key of one generation, sealed by a keyring term.
    pub fn project_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        generation: u64,
        term: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        nonzero(term)?;
        Self::create(
            Purpose::ProjectKey,
            authority,
            Some(project),
            None,
            [generation, term],
        )
    }

    // A secret's value at one revision, sealed by a project data key.
    pub fn value(
        authority: AuthorityEpoch,
        project: ProjectId,
        secret: SecretId,
        revision: u64,
        generation: u64,
    ) -> Result<Self> {
        Self::versioned(
            Purpose::Value,
            authority,
            project,
            secret.as_uuid(),
            [revision, generation],
        )
    }

    // The password of a credential issued for one attempt, sealed by a
    // project data key.
    pub fn credential(
        authority: AuthorityEpoch,
        project: ProjectId,
        credential: CredentialId,
        generation: u64,
    ) -> Result<Self> {
        Self::data_key(
            Purpose::Credential,
            authority,
            project,
            credential.as_uuid(),
            generation,
        )
    }

    // A workload identity signing key, sealed by the root key.
    pub fn identity_key(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::IdentityKey, authority, key)
    }

    // The cluster's ACME account, its key and external binding, sealed by the
    // root key.
    pub fn acme_account(authority: AuthorityEpoch, account: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::AcmeAccount, authority, account)
    }

    // The private key of one certificate that edges serve, sealed by the root
    // key.
    pub fn tls_key(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::TlsKey, authority, key)
    }

    // The SSH gateway's host key, which every controller presents, sealed by
    // the root key.
    pub fn ssh_host_key(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::SshHostKey, authority, key)
    }

    // The key of the cluster's own certificate authority, sealed by the root
    // key.
    pub fn cluster_ca_key(authority: AuthorityEpoch, cluster: ClusterId) -> Result<Self> {
        Self::of_cluster(Purpose::ClusterCaKey, authority, cluster.as_uuid())
    }

    // The key of the authority for egress gateways, sealed by the root key.
    pub fn gateway_authority_key(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::GatewayAuthorityKey, authority, key)
    }

    // An OpenID Connect provider's client secret, sealed by the root key.
    pub fn oidc_client_secret(authority: AuthorityEpoch, provider: OidcId) -> Result<Self> {
        Self::of_cluster(Purpose::OidcClientSecret, authority, provider.as_uuid())
    }

    // The password of a shared address's BGP sessions, sealed by the root key.
    pub fn bgp_password(authority: AuthorityEpoch, address: SharedAddressId) -> Result<Self> {
        Self::of_cluster(Purpose::BgpPassword, authority, address.as_uuid())
    }

    // The key that signs SSH certificates for sessions, sealed by the root
    // key.
    pub fn sign_in_ssh_key(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::SignInSshKey, authority, key)
    }

    // What a link to a sandbox's file says, sealed by the root key.
    pub fn file_link(authority: AuthorityEpoch) -> Result<Self> {
        Self::create(Purpose::FileLink, authority, None, None, [0, 0])
    }

    // What the names and the seals of the cluster's backups in a bucket derive
    // from, sealed by the root key.
    pub fn offsite_key(authority: AuthorityEpoch) -> Result<Self> {
        Self::create(Purpose::OffsiteKey, authority, None, None, [0, 0])
    }

    // The secret key for a bucket with backups, sealed by the root key.
    pub fn offsite_credentials(authority: AuthorityEpoch, key: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::OffsiteCredentials, authority, key)
    }

    // One version of a project's KMS key, sealed by the project's data key of
    // `generation`.
    pub fn kms_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        key: KmsKeyId,
        version: u64,
        generation: u64,
    ) -> Result<Self> {
        Self::versioned(
            Purpose::KmsKey,
            authority,
            project,
            key.as_uuid(),
            [version, generation],
        )
    }

    // Root `root` of a project's certificate authority `ca`, sealed by the
    // project's data key of `generation`.
    pub fn ca_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        ca: AuthorityId,
        root: u64,
        generation: u64,
    ) -> Result<Self> {
        Self::versioned(
            Purpose::CaKey,
            authority,
            project,
            ca.as_uuid(),
            [root, generation],
        )
    }

    // The key of one snapshot file's payload, sealed by the root key.
    pub fn snapshot_key(authority: AuthorityEpoch, snapshot: Uuid) -> Result<Self> {
        Self::of_cluster(Purpose::SnapshotKey, authority, snapshot)
    }

    // One chunk of a snapshot file's payload, sealed by its key. The index
    // and the last flag keep chunks from being reordered or cut off.
    pub fn snapshot_chunk(
        authority: AuthorityEpoch,
        snapshot: Uuid,
        index: u64,
        last: bool,
    ) -> Result<Self> {
        Self::create(
            Purpose::SnapshotChunk,
            authority,
            None,
            Some(snapshot),
            [index, u64::from(last)],
        )
    }

    // The data key of one checkpoint, sealed by its project's data key of
    // `generation`.
    pub fn checkpoint_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        checkpoint: CheckpointId,
        generation: u64,
    ) -> Result<Self> {
        Self::data_key(
            Purpose::CheckpointKey,
            authority,
            project,
            checkpoint.as_uuid(),
            generation,
        )
    }

    // The data key of one volume, sealed by its project's data key of
    // `generation`.
    pub fn volume_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        volume: VolumeKeyId,
        generation: u64,
    ) -> Result<Self> {
        Self::data_key(
            Purpose::VolumeKey,
            authority,
            project,
            volume.as_uuid(),
            generation,
        )
    }

    // The data key of one ledger, sealed by its project's data key of
    // `generation`.
    pub fn ledger_key(
        authority: AuthorityEpoch,
        project: ProjectId,
        ledger: LedgerId,
        generation: u64,
    ) -> Result<Self> {
        Self::data_key(
            Purpose::LedgerKey,
            authority,
            project,
            ledger.as_uuid(),
            generation,
        )
    }

    // The root of a sealed file, the one numbered `file` of the artifact
    // `artifact`, whose plaintext is `length` bytes. The artifact's key is its
    // own, so no cluster is bound.
    pub(crate) fn file_root(artifact: Uuid, file: u8, length: u64) -> Result<Self> {
        identity(artifact)?;
        Ok(Self {
            purpose: Purpose::FileRoot,
            authority: AuthorityEpoch::from_uuid(Uuid::nil()),
            project: Uuid::nil(),
            secret: artifact,
            numbers: [u64::from(file), length],
        })
    }

    // What the root key seals for the whole cluster.
    fn of_cluster(purpose: Purpose, authority: AuthorityEpoch, secret: Uuid) -> Result<Self> {
        Self::create(purpose, authority, None, Some(secret), [0, 0])
    }

    // What a project's data key of `generation` seals once.
    fn data_key(
        purpose: Purpose,
        authority: AuthorityEpoch,
        project: ProjectId,
        secret: Uuid,
        generation: u64,
    ) -> Result<Self> {
        nonzero(generation)?;
        Self::create(
            purpose,
            authority,
            Some(project),
            Some(secret),
            [generation, 0],
        )
    }

    // What a project's data key seals a version of; `numbers` are the version
    // and the generation of that key.
    fn versioned(
        purpose: Purpose,
        authority: AuthorityEpoch,
        project: ProjectId,
        secret: Uuid,
        numbers: [u64; 2],
    ) -> Result<Self> {
        for number in numbers {
            nonzero(number)?;
        }
        Self::create(purpose, authority, Some(project), Some(secret), numbers)
    }

    fn create(
        purpose: Purpose,
        authority: AuthorityEpoch,
        project: Option<ProjectId>,
        secret: Option<Uuid>,
        numbers: [u64; 2],
    ) -> Result<Self> {
        let project = project.map(|project| project.as_uuid());
        for id in [Some(authority.as_uuid()), project, secret]
            .into_iter()
            .flatten()
        {
            identity(id)?;
        }
        Ok(Self {
            purpose,
            authority,
            project: project.unwrap_or_default(),
            secret: secret.unwrap_or_default(),
            numbers,
        })
    }

    fn aad(self) -> [u8; 73] {
        let mut aad = [0; 73];
        aad[..8].copy_from_slice(HEADER);
        aad[8] = self.purpose as u8;
        aad[9..25].copy_from_slice(self.authority.as_uuid().as_bytes());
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
        rand::fill(bytes.as_mut())?;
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
        let bytes = read_private_at(&directory, &name, len_u64(KEY_BYTES))?;
        Self::from_bytes(&bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let bytes: [u8; KEY_BYTES] = bytes
            .try_into()
            .map_err(|error| Error::invalid("a sealing key must be 32 bytes").with_source(error))?;
        Ok(Self(Zeroizing::new(bytes)))
    }

    // The key's bytes, to seal it under another key, split it into shares,
    // or hand it to a peer controller.
    pub fn expose(&self) -> &[u8] {
        self.0.as_ref()
    }

    fn prepare(&self) -> Result<PreparedKey> {
        Ok(PreparedKey(RandomizedNonceKey::new(
            &AES_256_GCM,
            self.0.as_ref(),
        )?))
    }

    pub fn seal(&self, context: Context, plaintext: &[u8]) -> Result<Vec<u8>> {
        let mut envelope = Vec::new();
        self.prepare()?
            .seal_into(context, plaintext, &mut envelope)?;
        Ok(envelope)
    }

    pub fn open(&self, context: Context, envelope: &[u8]) -> Result<Value> {
        self.prepare()?.open(context, envelope)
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
        expand(self, VOLUME_CIPHER_INFO)
    }
}

// A sealing key that is ready to seal and open.
struct PreparedKey(RandomizedNonceKey);

impl PreparedKey {
    // Puts the envelope of `plaintext` into `envelope`, in place of what that
    // held.
    fn seal_into(&self, context: Context, plaintext: &[u8], envelope: &mut Vec<u8>) -> Result<()> {
        if plaintext.len() > MAX_SECRET_BYTES {
            return Err(Error::invalid(format!(
                "a secret holds at most {MAX_SECRET_BYTES} bytes"
            )));
        }

        // Growing it later would leave a copy of the plaintext behind.
        envelope.clear();
        envelope.reserve(ENVELOPE_OVERHEAD + plaintext.len());
        envelope.extend_from_slice(HEADER);
        envelope.extend_from_slice(&[0; NONCE_BYTES]);
        envelope.extend_from_slice(plaintext);
        let (header, body) = envelope.split_at_mut(HEADER.len() + NONCE_BYTES);
        let sealed = self
            .0
            .seal_in_place_separate_tag(Aad::from(context.aad()), body);
        let (nonce, tag) = match sealed {
            Ok(sealed) => sealed,
            Err(error) => {
                body.zeroize();
                return Err(error.into());
            }
        };
        header[HEADER.len()..].copy_from_slice(nonce.as_ref());
        envelope.extend_from_slice(tag.as_ref());
        Ok(())
    }

    fn open(&self, context: Context, envelope: &[u8]) -> Result<Value> {
        if !(ENVELOPE_OVERHEAD..=ENVELOPE_OVERHEAD + MAX_SECRET_BYTES).contains(&envelope.len())
            || &envelope[..HEADER.len()] != HEADER
        {
            return Err(Error::corrupt("a sealed secret is damaged"));
        }

        let nonce =
            Nonce::try_assume_unique_for_key(&envelope[HEADER.len()..HEADER.len() + NONCE_BYTES])?;
        let mut plaintext = Zeroizing::new(envelope[HEADER.len() + NONCE_BYTES..].to_vec());
        let length = self
            .0
            .open_in_place(nonce, Aad::from(context.aad()), &mut plaintext)
            .map_err(|error| {
                Error::corrupt("a sealed secret does not open under its key").with_source(error)
            })?
            .len();
        plaintext.truncate(length);
        Ok(Value::new(plaintext))
    }
}

// Another key from `key`, set apart from the others by `info`.
fn expand<const N: usize>(key: &SealingKey, info: &[u8]) -> Result<Zeroizing<[u8; N]>> {
    let mut expanded = Zeroizing::new([0; N]);
    Salt::new(HKDF_SHA256, &[])
        .extract(key.expose())
        .expand(&[info], KeyBytes(N))?
        .fill(expanded.as_mut())?;
    Ok(expanded)
}

struct KeyBytes(usize);

impl KeyType for KeyBytes {
    fn len(&self) -> usize {
        self.0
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
