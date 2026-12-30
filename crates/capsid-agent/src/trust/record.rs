use std::{
    collections::BTreeMap,
    ffi::OsStr,
    fs,
    io::Write as _,
    os::{fd::AsFd, unix::ffi::OsStrExt},
    path::Path,
};

use capsid_core::{IgnoreNotFound, diagnostic, files, units::MIB};
use capsid_guest::Result;
use capsid_protocol::{ContentDigest, read_bounded};
use rustix::fs::{Mode, OFlags, openat};
use serde::{Deserialize, Serialize};

use crate::trust::{CHROMIUM_POLICY, COPIES, body, certificates};

pub(crate) const MAX_BUNDLE_BYTES: u64 = 4 * MIB;

const FILE: &str = "trust.json";

// Below these an image's own tool writes bundles from the copy that it was
// offered.
const STORES: [&str; 4] = [
    "etc/ssl/",
    "etc/pki/",
    "etc/ca-certificates/",
    "var/lib/ca-certificates/",
];

// The characters of a certificate's base64 that tell it from every other: its
// serial number is among the first bytes.
const PREFIX_CHARS: usize = 64;

// The links that such a tool makes to the copy have its name.
const COPY_NAME: &[u8] = b"capsid-gateway.";

// What the agent changed in an image so that its programs trust the gateway,
// which a commit takes out again.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Record {
    pub(crate) certificate: String,

    // Each bundle's digest before the certificate joined it, by its path.
    bundles: BTreeMap<String, ContentDigest>,
}

// What a commit keeps of a file.
pub(crate) enum Committed {
    Everything,

    Without(Vec<u8>),

    // The image has the same file already, or has to do without this one.
    Nothing,
}

impl Record {
    pub(crate) fn new(certificate: String) -> Self {
        Self {
            certificate,
            bundles: BTreeMap::new(),
        }
    }

    pub(crate) fn load(state: impl AsFd) -> Result<Option<Self>> {
        let Some(file) = openat(
            state,
            FILE,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .ignore_not_found()?
        else {
            return Ok(None);
        };
        let bytes = read_bounded(fs::File::from(file), MAX_BUNDLE_BYTES)?;
        Ok(Some(serde_json::from_slice(&bytes)?))
    }

    pub(crate) fn save(&self, state: impl AsFd) -> Result<()> {
        let bytes = serde_json::to_vec(self)?;
        Ok(files::atomic_write_at(state, FILE, 0o600, |file| {
            file.write_all(&bytes)
        })?)
    }

    pub(crate) fn note(&mut self, path: &str, content: &[u8]) {
        self.bundles
            .insert(relative(path).to_owned(), ContentDigest::of(content));
    }

    // `path` is where `name` of the image is now.
    pub(crate) fn committed(&self, name: &[u8], path: &Path, size: u64) -> Result<Committed> {
        let original = OsStr::from_bytes(name)
            .to_str()
            .and_then(|name| self.bundles.get(name));
        let may_hold = original.is_some()
            || STORES
                .iter()
                .any(|store| name.starts_with(store.as_bytes()));
        if !may_hold || size > MAX_BUNDLE_BYTES {
            return Ok(Committed::Everything);
        }

        let whole = fs::read(path)?;
        let content = without(&whole, self.certificate.as_bytes());
        if self.is_in(content.as_deref().unwrap_or(&whole)) {
            diagnostic::warning!(
                "{} is left out of the commit, since it has the gateway's certificate in a form that can't be taken out",
                path.display()
            );
            return Ok(Committed::Nothing);
        }

        let Some(content) = content else {
            return Ok(Committed::Everything);
        };
        if content.is_empty() || original == Some(&ContentDigest::of(&content)) {
            return Ok(Committed::Nothing);
        }
        Ok(Committed::Without(content))
    }

    // Whether the certificate is in what a tool made of its copy, such as a store
    // of Java or OpenSSL's trusted certificates.
    fn is_in(&self, content: &[u8]) -> bool {
        let text = body(&self.certificate);
        let prefix = text.get(..PREFIX_CHARS).unwrap_or(&text).as_bytes();
        find(content, prefix).is_some()
            || certificates(&self.certificate)
                .iter()
                .any(|der| find(content, der).is_some())
    }
}

pub(crate) fn is_written(path: &[u8]) -> bool {
    COPIES
        .iter()
        .map(|(_, copy)| *copy)
        .chain([CHROMIUM_POLICY])
        .any(|copy| relative(copy).as_bytes() == path)
}

pub(crate) fn is_copy(target: &Path) -> bool {
    target
        .file_name()
        .is_some_and(|name| name.as_bytes().starts_with(COPY_NAME))
}

fn relative(path: &str) -> &str {
    path.trim_start_matches('/')
}

fn find(content: &[u8], part: &[u8]) -> Option<usize> {
    content
        .windows(part.len())
        .position(|window| window == part)
}

fn without(content: &[u8], certificate: &[u8]) -> Option<Vec<u8>> {
    let mut rest = content;
    let mut kept = Vec::with_capacity(content.len());
    while let Some(start) = find(rest, certificate) {
        kept.extend_from_slice(&rest[..start]);
        rest = &rest[start + certificate.len()..];
    }

    if rest.len() == content.len() {
        return None;
    }

    kept.extend_from_slice(rest);
    Some(kept)
}
