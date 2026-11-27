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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;

    #[test]
    fn test_input_preserves_binary_bytes_and_rejects_excess_data() -> testing::Result {
        let input = b"password\0\xff\n";
        assert_eq!(Value::read_from(input.as_slice())?.expose(), input);
        assert_eq!(
            Value::read_from(vec![0xff; MAX_SECRET_BYTES].as_slice())?
                .expose()
                .len(),
            MAX_SECRET_BYTES
        );
        assert!(Value::read_from(vec![0xff; MAX_SECRET_BYTES + 1].as_slice()).is_err());
        Ok(())
    }
}
