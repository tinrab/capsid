use std::{fmt, io::Read};

use aws_lc_rs::constant_time;
use capsid_core::len_u64;
use capsid_protocol::secrets::MAX_SECRET_BYTES;
use zeroize::Zeroizing;

use crate::error::{Error, Result};

pub struct Value(Zeroizing<Vec<u8>>);

impl Value {
    pub fn new(bytes: Zeroizing<Vec<u8>>) -> Self {
        Self(bytes)
    }

    pub fn read_from(reader: impl Read) -> Result<Self> {
        let mut bytes = Zeroizing::new(Vec::new());
        reader
            .take(len_u64(MAX_SECRET_BYTES) + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(Error::invalid(format!(
                "a secret holds at most {MAX_SECRET_BYTES} bytes"
            )));
        }
        Ok(Self(bytes))
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }

    // Compares in constant time, so a mismatch reveals nothing about the value.
    pub fn matches(&self, bytes: &[u8]) -> bool {
        constant_time::verify_slices_are_equal(&self.0, bytes).is_ok()
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("secret::Value([redacted])")
    }
}
