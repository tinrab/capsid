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
    let bytes = <[u8; SHA256_BYTES]>::try_from(bytes.as_slice()).map_err(|error| {
        Error::internal("nix32 decoded a sha256 hash to the wrong length").with_source(error)
    })?;
    Ok(ContentDigest::from_bytes(bytes))
}

// The hash as Nix writes it: `sha256:` and nix32.
pub fn format_sha256(digest: &ContentDigest) -> String {
    format!("{SHA256}{}", nix32::encode(&digest.to_bytes()))
}
