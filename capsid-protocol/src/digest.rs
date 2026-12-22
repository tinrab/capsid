use std::{
    fmt,
    io::{self, Read, Write},
    str::FromStr,
};

use capsid_core::len_u64;
use capsid_oci_spec::{Digest as OciDigest, DigestAlgorithm};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

const PREFIX: &str = "sha256:";

const HEX_LENGTH: usize = 64;

const DIGEST_BYTES: usize = 32;

const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DigestError {
    #[error("only sha256 digests are supported")]
    Algorithm,

    #[error("a sha256 digest has 64 lowercase hexadecimal digits")]
    Encoding,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(try_from = "String", into = "String")]
pub struct ContentDigest(String);

impl ContentDigest {
    pub fn of(bytes: &[u8]) -> Self {
        let mut hasher = Hasher::default();
        hasher.update(bytes);
        hasher.digest()
    }

    pub fn read(source: impl Read) -> io::Result<Self> {
        let mut reader = HashingReader::new(source);
        io::copy(&mut reader, &mut io::sink())?;
        Ok(reader.digest())
    }

    pub fn from_hex(hex: &str) -> Result<Self, DigestError> {
        if hex.len() != HEX_LENGTH
            || !hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(DigestError::Encoding);
        }
        Ok(Self(hex.to_owned()))
    }

    pub fn from_bytes(bytes: [u8; DIGEST_BYTES]) -> Self {
        let hex = bytes
            .iter()
            .fold(String::with_capacity(HEX_LENGTH), |mut hex, byte| {
                hex.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
                hex.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
                hex
            });
        Self(hex)
    }

    pub fn to_bytes(&self) -> [u8; DIGEST_BYTES] {
        let mut bytes = [0; DIGEST_BYTES];
        let (pairs, _) = self.0.as_bytes().as_chunks::<2>();
        for (byte, [high, low]) in bytes.iter_mut().zip(pairs) {
            *byte = (hex_value(*high) << 4) | hex_value(*low);
        }
        bytes
    }

    pub fn hex(&self) -> &str {
        &self.0
    }
}

// A digit that `from_hex` admitted: `0-9` or `a-f`.
fn hex_value(digit: u8) -> u8 {
    match digit {
        b'0'..=b'9' => digit - b'0',
        _ => digit - b'a' + 10,
    }
}

impl fmt::Display for ContentDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{PREFIX}{}", self.0)
    }
}

impl FromStr for ContentDigest {
    type Err = DigestError;

    fn from_str(value: &str) -> Result<Self, DigestError> {
        Self::from_hex(value.strip_prefix(PREFIX).ok_or(DigestError::Algorithm)?)
    }
}

impl TryFrom<&OciDigest> for ContentDigest {
    type Error = DigestError;

    fn try_from(value: &OciDigest) -> Result<Self, DigestError> {
        if value.algorithm() != DigestAlgorithm::Sha256 {
            return Err(DigestError::Algorithm);
        }
        Self::from_hex(value.encoded())
    }
}

impl TryFrom<String> for ContentDigest {
    type Error = DigestError;

    fn try_from(value: String) -> Result<Self, DigestError> {
        value.parse()
    }
}

impl From<ContentDigest> for String {
    fn from(digest: ContentDigest) -> Self {
        digest.to_string()
    }
}

// The name of a file or directory that holds content: the hex form of its
// digest, without the algorithm.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HexDigest(pub ContentDigest);

impl FromStr for HexDigest {
    type Err = DigestError;

    fn from_str(name: &str) -> Result<Self, DigestError> {
        ContentDigest::from_hex(name).map(Self)
    }
}

// Columns hold the `sha256:<hex>` form, like JSON.
capsid_core::sql_text!(ContentDigest);

#[derive(Clone, Default)]
pub struct Hasher {
    state: Sha256,
    bytes: u64,
}

impl Hasher {
    pub fn update(&mut self, bytes: &[u8]) {
        self.state.update(bytes);
        self.bytes += len_u64(bytes.len());
    }

    pub fn length(&self) -> u64 {
        self.bytes
    }

    pub fn digest(&self) -> ContentDigest {
        ContentDigest(format!("{:x}", self.state.clone().finalize()))
    }
}

pub struct HashingReader<R> {
    inner: R,
    hasher: Hasher,
}

impl<R> HashingReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Hasher::default(),
        }
    }

    pub fn length(&self) -> u64 {
        self.hasher.length()
    }

    pub fn digest(&self) -> ContentDigest {
        self.hasher.digest()
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.hasher.update(&buffer[..count]);
        Ok(count)
    }
}

pub struct HashingWriter<W> {
    inner: W,
    hasher: Hasher,
}

impl<W> HashingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            hasher: Hasher::default(),
        }
    }

    pub fn length(&self) -> u64 {
        self.hasher.length()
    }

    pub fn digest(&self) -> ContentDigest {
        self.hasher.digest()
    }

    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(bytes)?;
        self.hasher.update(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_digests_parse_only_prefixed_lowercase_sha256() -> Result {
        let hex = "a".repeat(64);
        let digest: ContentDigest = format!("sha256:{hex}").parse()?;
        assert_eq!(digest.hex(), hex);
        assert_eq!(digest.to_string(), format!("sha256:{hex}"));
        assert_eq!(ContentDigest::from_bytes(digest.to_bytes()), digest);
        assert_eq!(ContentDigest::of(b"").to_bytes()[0], 0xe3);
        assert_eq!(hex.parse::<ContentDigest>(), Err(DigestError::Algorithm));
        assert_eq!(
            format!("sha512:{hex}").parse::<ContentDigest>(),
            Err(DigestError::Algorithm)
        );
        for value in ["A".repeat(64), "a".repeat(63), "../../outside".to_owned()] {
            assert_eq!(
                format!("sha256:{value}").parse::<ContentDigest>(),
                Err(DigestError::Encoding)
            );
        }
        Ok(())
    }

    #[test]
    fn test_readers_writers_and_slices_agree() -> Result {
        let expected = ContentDigest::of(b"payload");
        assert_eq!(ContentDigest::read(b"payload".as_slice())?, expected);
        let mut writer = HashingWriter::new(Vec::new());
        writer.write_all(b"pay")?;
        writer.write_all(b"load")?;
        assert_eq!(writer.digest(), expected);
        assert_eq!(writer.length(), 7);
        assert_eq!(writer.into_inner(), b"payload");
        Ok(())
    }

    #[test]
    fn test_oci_digests_convert_only_for_sha256() -> Result {
        let oci: OciDigest = format!("sha256:{}", "b".repeat(64)).parse()?;
        assert_eq!(ContentDigest::try_from(&oci)?.to_string(), oci.to_string());
        let other: OciDigest = format!("sha512:{}", "b".repeat(128)).parse()?;
        assert_eq!(ContentDigest::try_from(&other), Err(DigestError::Algorithm));
        Ok(())
    }
}
