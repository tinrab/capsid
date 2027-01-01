use std::{fmt, sync::Arc};

use aws_lc_rs::{
    aead::{AES_256_GCM_SIV, Aad, LessSafeKey, Nonce, UnboundKey},
    cipher::{AES_256, EncryptingKey, EncryptionContext, UnboundCipherKey},
    iv::FixedLength,
    rand,
};
use capsid_model::ShardId;
use zeroize::Zeroizing;

use crate::{
    conversion::{to_u32, to_usize},
    error::{Error, Result},
    secret::{KEY_BYTES, SealingKey, TAG_BYTES, expand},
};

// What sets the two keys of a shard apart from each other and from other
// keys that HKDF could expand from the same data key.
const ENTRY_INFO: &[u8] = b"capsid ledger entries aes-256-gcm-siv";

const SNAPSHOT_INFO: &[u8] = b"capsid ledger snapshots aes-256-ctr";

const SHARD_INFO: &[u8] = b"capsid ledger shard ";

const BLOCK_BYTES: u64 = 16;

// What an entry's ciphertext adds to its bytes.
pub const ENTRY_OVERHEAD: usize = TAG_BYTES;

// The counter block that a snapshot's file starts with.
pub const SNAPSHOT_IV_BYTES: usize = 16;

impl SealingKey {
    // The data key of one shard of the ledger that this is the data key of.
    pub fn of_ledger_shard(&self, shard: ShardId) -> Result<Self> {
        let info = [SHARD_INFO, shard.as_uuid().as_bytes()].concat();
        Ok(Self(expand(self, &info)?))
    }
}

// How a worker keeps one shard of a ledger on its disk, under keys expanded from
// the shard's data key: each entry sealed with AES-256-GCM-SIV, whose nonce is
// the entry's index and generation, and each snapshot with AES-256-CTR from
// a random counter block, so a part at any offset reads alone. GCM-SIV only
// shows that two entries are equal if a position ever took two.
#[derive(Clone)]
pub struct LedgerCipher(Arc<Keys>);

struct Keys {
    entries: LessSafeKey,

    snapshots: EncryptingKey,
}

impl fmt::Debug for LedgerCipher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LedgerCipher([redacted])")
    }
}

impl LedgerCipher {
    pub fn create(key: &SealingKey) -> Result<Self> {
        let entries = expand::<KEY_BYTES>(key, ENTRY_INFO)?;
        let snapshots = expand::<KEY_BYTES>(key, SNAPSHOT_INFO)?;
        Ok(Self(Arc::new(Keys {
            entries: LessSafeKey::new(UnboundKey::new(&AES_256_GCM_SIV, entries.as_ref())?),
            snapshots: EncryptingKey::ctr(UnboundCipherKey::new(&AES_256, snapshots.as_ref())?)?,
        })))
    }

    pub fn seal_entry(&self, index: u64, generation: u64, data: &[u8]) -> Result<Vec<u8>> {
        let mut sealed = Vec::with_capacity(data.len() + ENTRY_OVERHEAD);
        sealed.extend_from_slice(data);
        self.0.entries.seal_in_place_append_tag(
            nonce(index, generation)?,
            Aad::from(aad(index, generation)),
            &mut sealed,
        )?;
        Ok(sealed)
    }

    pub fn open_entry(&self, index: u64, generation: u64, mut sealed: Vec<u8>) -> Result<Vec<u8>> {
        let length = self
            .0
            .entries
            .open_in_place(
                nonce(index, generation)?,
                Aad::from(aad(index, generation)),
                &mut sealed,
            )
            .map_err(|error| {
                Error::corrupt(format!(
                    "ledger entry {index} of generation {generation} does not open under its key"
                ))
                .with_source(error)
            })?
            .len();
        sealed.truncate(length);
        Ok(sealed)
    }

    // A new snapshot's counter block.
    pub fn snapshot_iv() -> Result<[u8; SNAPSHOT_IV_BYTES]> {
        let mut iv = [0; SNAPSHOT_IV_BYTES];
        rand::fill(&mut iv)?;
        Ok(iv)
    }

    // Encrypts or decrypts, which in CTR mode are one operation, the bytes
    // of a snapshot at `offset` of its plaintext.
    pub fn apply_snapshot(
        &self,
        iv: &[u8; SNAPSHOT_IV_BYTES],
        offset: u64,
        data: &mut [u8],
    ) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }

        let block = offset / BLOCK_BYTES;
        let skip = to_usize(offset % BLOCK_BYTES, "snapshot offset")?;
        let counter = u128::from_be_bytes(*iv).wrapping_add(u128::from(block));
        let mut buffer = Zeroizing::new(vec![0; skip + data.len()]);
        buffer[skip..].copy_from_slice(data);
        self.0.snapshots.less_safe_encrypt(
            &mut buffer,
            EncryptionContext::Iv128(FixedLength::from(counter.to_be_bytes())),
        )?;
        data.copy_from_slice(&buffer[skip..]);
        Ok(())
    }
}

fn nonce(index: u64, generation: u64) -> Result<Nonce> {
    let mut nonce = [0; 12];
    nonce[..8].copy_from_slice(&index.to_be_bytes());
    nonce[8..].copy_from_slice(&to_u32(generation, "ledger generation")?.to_be_bytes());
    Ok(Nonce::assume_unique_for_key(nonce))
}

fn aad(index: u64, generation: u64) -> [u8; 16] {
    let mut aad = [0; 16];
    aad[..8].copy_from_slice(&index.to_be_bytes());
    aad[8..].copy_from_slice(&generation.to_be_bytes());
    aad
}

#[cfg(test)]
mod tests {
    use capsid_core::len_u64;

    use super::*;

    #[test]
    fn test_an_entry_opens_only_at_its_position() -> Result<()> {
        let cipher = LedgerCipher::create(&SealingKey::random()?)?;
        let sealed = cipher.seal_entry(7, 2, b"entry")?;
        assert_eq!(sealed.len(), 5 + ENTRY_OVERHEAD);
        assert!(!sealed.windows(5).any(|window| window == b"entry"));
        assert_eq!(cipher.open_entry(7, 2, sealed.clone())?, b"entry");
        assert!(cipher.open_entry(8, 2, sealed.clone()).is_err());
        assert!(cipher.open_entry(7, 3, sealed.clone()).is_err());
        let other = LedgerCipher::create(&SealingKey::random()?)?;
        assert!(other.open_entry(7, 2, sealed).is_err());
        Ok(())
    }

    #[test]
    fn test_snapshot_parts_at_any_offset_match_the_whole() -> Result<()> {
        let cipher = LedgerCipher::create(&SealingKey::random()?)?;
        let iv = LedgerCipher::snapshot_iv()?;
        let plain: Vec<u8> = (0..100u8).collect();
        let mut whole = plain.clone();
        cipher.apply_snapshot(&iv, 0, &mut whole)?;
        assert_ne!(whole, plain);
        let mut parts = plain.clone();
        for (start, end) in [(0, 5), (5, 37), (37, 100)] {
            cipher.apply_snapshot(&iv, len_u64(start), &mut parts[start..end])?;
        }
        assert_eq!(parts, whole);
        cipher.apply_snapshot(&iv, 0, &mut parts)?;
        assert_eq!(parts, plain);
        Ok(())
    }
}
