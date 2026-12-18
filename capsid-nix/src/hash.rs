use std::fmt::Write;

use capsid_protocol::ContentDigest;

use crate::{Error, Result, nix32};

const SHA256: &str = "sha256:";

const SHA256_BYTES: usize = 32;

// A `sha256:` hash as a `.narinfo` writes it, in nix32 or base 16.
pub fn parse_sha256(text: &str) -> Result<ContentDigest> {
    let encoded = text
        .strip_prefix(SHA256)
        .ok_or_else(|| Error::invalid(format!("{text:?} is not a sha256 hash")))?;
    if let Ok(digest) = ContentDigest::from_hex(encoded) {
        return Ok(digest);
    }

    let bytes = nix32::decode(encoded, SHA256_BYTES)?;
    let hex = bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    });
    ContentDigest::from_hex(&hex).map_err(|error| Error::invalid(error.to_string()))
}

// The hash as Nix writes it: `sha256:` and nix32.
pub fn format_sha256(digest: &ContentDigest) -> Result<String> {
    let hex = digest.hex();
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&hex[at..at + 2], 16))
        .collect::<Result<Vec<u8>, _>>()
        .map_err(|error| Error::invalid(error.to_string()))?;
    Ok(format!("{SHA256}{}", nix32::encode(&bytes)))
}

#[cfg(test)]
mod tests {
    use super::*;

    // The blender-5.0.1 NAR from cache.nixos.org and its `.narinfo`: the
    // SHA-256 of the files against the hashes the cache wrote.
    const NAR_HASH: &str = "sha256:07mxdvk5lnn2badl9lydpyabkdmi14srbjlp6nic6y1arx7whdaw";

    const NAR_HEX: &str = "5c35c84fcf2a78c3a23597ca953509b1b6b994bfcdd3449b5ac25a5ae66ebd1e";

    const FILE_HASH: &str = "sha256:0iq85fmqkfzklikjvdmcy7qwdy80163zczzg3jzijjvjhwmgqbsv";

    const FILE_HEX: &str = "5b2ffc2a87724b19bf1cef7ff6870900f9c6f1f1acb62d67a4f3bb89ab2b0847";

    #[test]
    fn test_hashes_read_and_write_as_the_cache_writes_them() -> Result<()> {
        for (nix, hex) in [(NAR_HASH, NAR_HEX), (FILE_HASH, FILE_HEX)] {
            let digest = parse_sha256(nix)?;
            assert_eq!(digest.hex(), hex);
            assert_eq!(format_sha256(&digest)?, nix);
            assert_eq!(parse_sha256(&format!("{SHA256}{hex}"))?, digest);
        }

        assert!(parse_sha256("md5:abc").is_err());
        assert!(parse_sha256("sha256:short").is_err());
        Ok(())
    }
}
