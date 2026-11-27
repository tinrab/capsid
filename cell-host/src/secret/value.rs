use std::{fmt, io::Read};

use zeroize::Zeroizing;

use crate::error::{Error, Result};

pub const MAX_SECRET_BYTES: usize = 64 * 1024;

pub struct Value(Zeroizing<Vec<u8>>);

impl Value {
    pub fn new(bytes: Zeroizing<Vec<u8>>) -> Self {
        Self(bytes)
    }

    pub fn read_from(reader: impl Read) -> Result<Self> {
        let mut bytes = Zeroizing::new(Vec::new());
        reader
            .take(MAX_SECRET_BYTES as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_SECRET_BYTES {
            return Err(Error::invalid("secret exceeds 64 KiB"));
        }
        Ok(Self(bytes))
    }

    pub fn expose(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretValue([redacted])")
    }
}
