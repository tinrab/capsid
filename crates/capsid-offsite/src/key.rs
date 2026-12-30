use std::{fmt, str::FromStr};

use aws_lc_rs::{
    aead::{AES_256_GCM_SIV, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey},
    hmac::{HMAC_SHA256, Key as HmacKey, sign},
    rand,
};
use capsid_core::encoding;
use capsid_host::secret::SealingKey;
use capsid_protocol::{ContentDigest, DigestError};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use crate::{
    error::{Error, Result},
    index::Space,
};

const KEY_BYTES: usize = 32;

const SPACE_LABEL: &[u8] = b"capsid offsite space";

const NAME_LABEL: &[u8] = b"capsid offsite piece name";

const PIECE_LABEL: &[u8] = b"capsid offsite piece key";

const INDEX_LABEL: &[u8] = b"capsid offsite index key";

// What the names and the keys of one space's pieces derive from. Equal pieces of
// one space are stored once, and nobody without the key can tell what a piece
// has, or that two spaces have the same one.
#[derive(Clone)]
pub struct Key(HmacKey);

impl fmt::Debug for Key {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Key([redacted])")
    }
}

impl Key {
    // The key of `space`, from the one that the cluster has for its bucket.
    pub fn new(cluster: &SealingKey, space: Space) -> Self {
        let cluster = HmacKey::new(HMAC_SHA256, cluster.expose());
        let derived = derive(&cluster, SPACE_LABEL, space.to_string().as_bytes());
        Self(HmacKey::new(HMAC_SHA256, derived.as_ref()))
    }

    pub fn name(&self, digest: &ContentDigest) -> PieceName {
        PieceName(*derive(&self.0, NAME_LABEL, &digest.to_bytes()))
    }

    // What somebody needs who reads or writes this one piece.
    pub fn piece(&self, digest: &ContentDigest) -> Piece {
        let key = derive(&self.0, PIECE_LABEL, &digest.to_bytes());
        Piece {
            name: self.name(digest),
            key: key.to_vec(),
        }
    }

    pub(crate) fn seal_index(&self, name: &str, mut content: Vec<u8>) -> Result<Vec<u8>> {
        let mut nonce = [0; NONCE_LEN];
        rand::fill(&mut nonce).map_err(Error::Cipher)?;
        let key = derive(&self.0, INDEX_LABEL, name.as_bytes());
        seal(key.as_ref(), nonce, name.as_bytes(), &mut content)?;
        content.extend_from_slice(&nonce);
        Ok(content)
    }

    pub(crate) fn open_index(&self, name: &str, sealed: &[u8]) -> Result<Vec<u8>> {
        let refused = || {
            Error::corrupt(format!(
                "the index of backup {name} does not open under this cluster's key"
            ))
        };
        let (sealed, nonce) = sealed.split_last_chunk().ok_or_else(refused)?;
        let key = derive(&self.0, INDEX_LABEL, name.as_bytes());
        open(key.as_ref(), *nonce, name.as_bytes(), sealed.to_vec())
            .map_err(|error| refused().with_source(error))
    }
}

// What a piece is called in the bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PieceName([u8; KEY_BYTES]);

capsid_core::text_serde!(PieceName);

impl fmt::Display for PieceName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&encoding::hex(&self.0))
    }
}

impl FromStr for PieceName {
    type Err = DigestError;

    fn from_str(name: &str) -> Result<Self, DigestError> {
        ContentDigest::from_hex(name).map(|name| Self(name.to_bytes()))
    }
}

// The name and the key of one piece. The key seals that content only, which is
// why every piece has the same nonce.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Piece {
    pub name: PieceName,

    #[serde(with = "encoding")]
    key: Vec<u8>,
}

impl fmt::Debug for Piece {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Piece")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl Piece {
    pub fn seal(&self, mut content: Vec<u8>) -> Result<Vec<u8>> {
        seal(&self.key, [0; NONCE_LEN], &self.name.0, &mut content)?;
        Ok(content)
    }

    // Fails for another content than that of `digest`, which a host with a pass
    // may have written.
    pub fn open(&self, sealed: Vec<u8>, digest: &ContentDigest) -> Result<Vec<u8>> {
        let damaged = || Error::corrupt(format!("piece {} in the bucket is damaged", self.name));
        let content = open(&self.key, [0; NONCE_LEN], &self.name.0, sealed)
            .map_err(|error| damaged().with_source(error))?;
        if ContentDigest::of(&content) != *digest {
            return Err(damaged());
        }
        Ok(content)
    }
}

fn derive(key: &HmacKey, label: &[u8], input: &[u8]) -> Zeroizing<[u8; KEY_BYTES]> {
    let tag = sign(key, &[label, input].concat());
    let mut derived = Zeroizing::new([0; KEY_BYTES]);
    derived.copy_from_slice(tag.as_ref());
    derived
}

fn seal(key: &[u8], nonce: [u8; NONCE_LEN], context: &[u8], content: &mut Vec<u8>) -> Result<()> {
    cipher(key)?
        .seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(context),
            content,
        )
        .map_err(Error::Cipher)
}

fn open(
    key: &[u8],
    nonce: [u8; NONCE_LEN],
    context: &[u8],
    mut sealed: Vec<u8>,
) -> Result<Vec<u8>> {
    let length = cipher(key)?
        .open_in_place(
            Nonce::assume_unique_for_key(nonce),
            Aad::from(context),
            &mut sealed,
        )
        .map_err(Error::Cipher)?
        .len();
    sealed.truncate(length);
    Ok(sealed)
}

fn cipher(key: &[u8]) -> Result<LessSafeKey> {
    UnboundKey::new(&AES_256_GCM_SIV, key)
        .map(LessSafeKey::new)
        .map_err(Error::Cipher)
}

#[cfg(test)]
mod tests {
    use capsid_model::ProjectId;

    use super::*;

    #[test]
    fn test_a_piece_opens_whole_under_its_own_name_and_projects_share_none() -> Result<()> {
        let cluster = SealingKey::random()?;
        let project = Key::new(&cluster, Space::Project(ProjectId::new()));
        let other = Key::new(&cluster, Space::Project(ProjectId::new()));
        let content = b"some rows".to_vec();
        let digest = ContentDigest::of(&content);
        let piece = project.piece(&digest);
        let sealed = piece.seal(content.clone())?;
        assert_eq!(piece.open(sealed.clone(), &digest)?, content);
        assert_ne!(piece.name, other.name(&digest));
        assert!(other.piece(&digest).open(sealed.clone(), &digest).is_err());

        let swapped = project.piece(&ContentDigest::of(b"other rows"));
        assert!(swapped.open(sealed.clone(), &digest).is_err());

        let mut changed = sealed.clone();
        changed[0] ^= 1;
        assert!(piece.open(changed, &digest).is_err());
        assert!(piece.open(sealed[1..].to_vec(), &digest).is_err());

        let poisoned = piece.seal(b"other rows".to_vec())?;
        assert!(piece.open(poisoned, &digest).is_err());

        let index = project.seal_index("newer", content.clone())?;
        assert_eq!(project.open_index("newer", &index)?, content);
        assert!(project.open_index("older", &index).is_err());
        Ok(())
    }
}
