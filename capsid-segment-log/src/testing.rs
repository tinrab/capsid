use capsid_error::Result;
use capsid_host::secret::{LedgerCipher, SealingKey};

// The cipher of the logs in tests, the same each time a store reopens.
pub(crate) fn fixed_cipher() -> Result<LedgerCipher> {
    let key = SealingKey::from_bytes(&[7; 32])?;
    Ok(LedgerCipher::create(&key)?)
}
