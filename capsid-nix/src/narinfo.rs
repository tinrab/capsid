// `.narinfo` (`protocols/binary-cache/narinfo.md`): lines of `Key: Value`
// that a binary cache serves for each store path, and the Ed25519 signature
// over its fingerprint `1;PATH;NARHASH;NARSIZE;REFERENCES`, the references
// being full paths, sorted, joined by commas.

use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use base64::{Engine, engine::general_purpose::STANDARD};
use capsid_protocol::ContentDigest;

use crate::{Error, Result, StorePath, format_sha256, parse_sha256};

const ED25519_KEY_BYTES: usize = 32;

// A cache's public key: `NAME:BASE64`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicKey {
    name: String,

    key: Vec<u8>,
}

impl PublicKey {
    pub fn parse(text: &str) -> Result<Self> {
        let (name, encoded) = text
            .split_once(':')
            .filter(|(name, _)| !name.is_empty())
            .ok_or_else(|| Error::invalid(format!("{text:?} is not a key, NAME:BASE64")))?;
        let key = STANDARD
            .decode(encoded)
            .ok()
            .filter(|key| key.len() == ED25519_KEY_BYTES)
            .ok_or_else(|| Error::invalid(format!("key {name} is not an Ed25519 public key")))?;
        Ok(Self {
            name: name.to_owned(),
            key,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NarInfo {
    pub store_path: StorePath,

    // The compressed archive, relative to the cache's URL.
    pub url: String,

    pub compression: String,

    pub file_hash: ContentDigest,

    pub file_size: u64,

    pub nar_hash: ContentDigest,

    pub nar_size: u64,

    pub references: Vec<StorePath>,

    // By the name of the key that made each.
    pub signatures: Vec<(String, Vec<u8>)>,
}

impl NarInfo {
    pub fn parse(text: &str) -> Result<Self> {
        let mut store_path = None;
        let mut url = None;
        let mut compression = None;
        let mut file_hash = None;
        let mut file_size = None;
        let mut nar_hash = None;
        let mut nar_size = None;
        let mut references = Vec::new();
        let mut signatures = Vec::new();
        for line in text.lines().filter(|line| !line.is_empty()) {
            let (key, value) = line
                .split_once(": ")
                .ok_or_else(|| Error::invalid(format!("narinfo line {line:?}")))?;
            match key {
                "StorePath" => store_path = Some(StorePath::parse(value)?),
                "URL" => url = Some(value.to_owned()),
                "Compression" => compression = Some(value.to_owned()),
                "FileHash" => file_hash = Some(parse_sha256(value)?),
                "FileSize" => file_size = Some(number(value)?),
                "NarHash" => nar_hash = Some(parse_sha256(value)?),
                "NarSize" => nar_size = Some(number(value)?),
                "References" => {
                    references = value
                        .split_whitespace()
                        .map(StorePath::parse)
                        .collect::<Result<_>>()?;
                }
                "Sig" => {
                    let (name, encoded) = value
                        .split_once(':')
                        .ok_or_else(|| Error::invalid(format!("signature {value:?}")))?;
                    let signature = STANDARD
                        .decode(encoded)
                        .map_err(|error| Error::invalid(format!("signature {name}: {error}")))?;
                    signatures.push((name.to_owned(), signature));
                }
                _ => {}
            }
        }

        let missing = |field: &str| Error::invalid(format!("narinfo has no {field}"));
        let url: String = url.ok_or_else(|| missing("URL"))?;
        if url.is_empty() || url.starts_with('/') || url.split('/').any(|part| part == "..") {
            return Err(Error::invalid(format!("narinfo URL {url:?}")));
        }
        Ok(Self {
            store_path: store_path.ok_or_else(|| missing("StorePath"))?,
            url,
            // The protocol's default when the field is missing.
            compression: compression.unwrap_or_else(|| "bzip2".to_owned()),
            file_hash: file_hash.ok_or_else(|| missing("FileHash"))?,
            file_size: file_size.ok_or_else(|| missing("FileSize"))?,
            nar_hash: nar_hash.ok_or_else(|| missing("NarHash"))?,
            nar_size: nar_size.ok_or_else(|| missing("NarSize"))?,
            references,
            signatures,
        })
    }

    pub fn fingerprint(&self) -> Result<String> {
        let mut references: Vec<String> = self.references.iter().map(ToString::to_string).collect();
        references.sort();
        Ok(format!(
            "1;{};{};{};{}",
            self.store_path,
            format_sha256(&self.nar_hash)?,
            self.nar_size,
            references.join(",")
        ))
    }

    // Passes when a signature by one of `keys` holds.
    pub fn verify(&self, keys: &[PublicKey]) -> Result<()> {
        let fingerprint = self.fingerprint()?;
        let refused = |reason: String| Error::Signature {
            path: self.store_path.to_string(),
            reason,
        };
        let mut names = Vec::new();
        for (name, signature) in &self.signatures {
            if let Some(key) = keys.iter().find(|key| &key.name == name) {
                // no-slop-allow: no-discarded-error -- the library's error says only that it failed
                return UnparsedPublicKey::new(&ED25519, &key.key)
                    .verify(fingerprint.as_bytes(), signature)
                    .map_err(|_| refused(format!("the signature by {name} does not hold")));
            }

            names.push(name.as_str());
        }
        Err(refused(format!(
            "signed only by [{}], none of the trusted keys",
            names.join(", ")
        )))
    }
}

fn number(value: &str) -> Result<u64> {
    value
        .parse()
        .map_err(|error| Error::invalid(format!("{value:?} is not a size: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BLENDER: &str = include_str!("testdata/blender.narinfo");

    const NIXOS: &str = "cache.nixos.org-1:6NCHdD59X431o0gWypbMrAURkbJ16ZPMQFGspcDShjY=";

    #[test]
    fn test_a_narinfo_from_the_cache_parses_and_its_signature_holds() -> Result<()> {
        let info = NarInfo::parse(BLENDER)?;
        assert_eq!(info.store_path.name(), "blender-5.0.1");
        assert_eq!(info.compression, "xz");
        assert_eq!(info.nar_size, 282_840_632);
        assert_eq!(info.file_size, 76_331_728);
        assert_eq!(info.references.len(), 62);
        info.verify(&[PublicKey::parse(NIXOS)?])?;

        let mut changed = info.clone();
        changed.nar_size += 1;
        assert!(changed.verify(&[PublicKey::parse(NIXOS)?]).is_err());
        let other = PublicKey::parse(&format!("other:{}", STANDARD.encode([7; 32])))?;
        assert!(info.verify(&[other]).is_err());
        Ok(())
    }

    #[test]
    fn test_a_narinfo_without_what_a_fetch_needs_is_refused() {
        let without_url: String = BLENDER
            .lines()
            .filter(|line| !line.starts_with("URL:"))
            .flat_map(|line| [line, "\n"])
            .collect();
        assert!(NarInfo::parse(&without_url).is_err());
        let escaping = BLENDER.replace("URL: nar/", "URL: ../");
        assert!(NarInfo::parse(&escaping).is_err());
        assert!(PublicKey::parse("nokey").is_err());
        assert!(PublicKey::parse("name:AAAA").is_err());
    }
}
