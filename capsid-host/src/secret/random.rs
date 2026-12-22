use aws_lc_rs::rand;
use capsid_core::encoding::hex;
use zeroize::Zeroizing;

use crate::error::Result;

// `bytes` random bytes from the system source, as lowercase hex.
pub fn random_hex(bytes: usize) -> Result<String> {
    let mut random = Zeroizing::new(vec![0; bytes]);
    rand::fill(&mut random)?;
    Ok(hex(&random))
}

// `length` random bytes from the system source.
pub fn random_bytes(length: usize) -> Result<Vec<u8>> {
    let mut random = vec![0; length];
    rand::fill(&mut random)?;
    Ok(random)
}
