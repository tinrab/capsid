use std::fmt::Write;

use aws_lc_rs::rand;
use zeroize::Zeroizing;

use crate::error::{Error, Result};

// `bytes` random bytes from the system source, as lowercase hex.
pub fn random_hex(bytes: usize) -> Result<String> {
    let mut random = Zeroizing::new(vec![0_u8; bytes]);
    // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
    rand::fill(&mut random).map_err(|_| Error::internal("random source failed"))?;
    let mut text = String::with_capacity(bytes * 2);
    for byte in random.iter() {
        let _ = write!(text, "{byte:02x}");
    }
    Ok(text)
}

// `length` random bytes from the system source.
pub fn random_bytes(length: usize) -> Result<Vec<u8>> {
    let mut random = vec![0_u8; length];
    // no-slop-allow: no-discarded-error -- aws-lc-rs reports `Unspecified`, which carries no detail
    rand::fill(&mut random).map_err(|_| Error::internal("random source failed"))?;
    Ok(random)
}
