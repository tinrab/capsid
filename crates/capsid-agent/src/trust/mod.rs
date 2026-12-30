mod java;
mod record;

use std::{collections::BTreeMap, os::fd::AsFd};

use base64::{Engine, engine::general_purpose::STANDARD};
use capsid_core::{ErrorReport, diagnostic, encoding};
use capsid_guest::{Error, Result};

pub(crate) use crate::trust::record::{Committed, Record, is_copy, is_written};
use crate::{identity::ApplicationRoot, trust::record::MAX_BUNDLE_BYTES};

const DIRECTORY: &str = "/run/capsid/trust";

// Where images keep the roots that their programs trust: Debian, Alpine, and
// Arch; Red Hat; SUSE; and images made with Nix.
const BUNDLES: [&str; 5] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/var/lib/ca-certificates/ca-bundle.pem",
    "/etc/ssl/certs/ca-bundle.crt",
];

// Nix checks the files in its store against their digests.
const NIX_STORE: &str = "/nix/store/";

// What tells which tool an image has for its roots, and the file from which that
// tool takes the certificate when it makes the bundle anew.
const COPIES: [(&str, &str); 5] = [
    (
        "/var/lib/dpkg",
        "/usr/local/share/ca-certificates/capsid-gateway.crt",
    ),
    (
        "/etc/apk",
        "/usr/local/share/ca-certificates/capsid-gateway.crt",
    ),
    (
        "/etc/pki/ca-trust/source/anchors",
        "/etc/pki/ca-trust/source/anchors/capsid-gateway.crt",
    ),
    (
        "/etc/pki/trust/anchors",
        "/etc/pki/trust/anchors/capsid-gateway.crt",
    ),
    (
        "/etc/ca-certificates/trust-source/anchors",
        "/etc/ca-certificates/trust-source/anchors/capsid-gateway.crt",
    ),
];

// Chromium keeps roots of its own, and takes others from its policies.
macro_rules! chromium_policies {
    ($suffix:literal) => {
        concat!("/etc/chromium/policies/managed", $suffix)
    };
}

const CHROMIUM_POLICIES: &str = chromium_policies!("");

const CHROMIUM_POLICY: &str = chromium_policies!("/capsid-gateway.json");

// Variables that name every root a program trusts, for programs that bring
// roots of their own.
const REPLACING: [&str; 9] = [
    "SSL_CERT_FILE",
    "CURL_CA_BUNDLE",
    "REQUESTS_CA_BUNDLE",
    "PIP_CERT",
    "GIT_SSL_CAINFO",
    "CARGO_HTTP_CAINFO",
    "AWS_CA_BUNDLE",
    "NIX_SSL_CERT_FILE",
    "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH",
];

// Variables that add to the roots a program has.
const ADDING: [&str; 2] = ["NODE_EXTRA_CA_CERTS", "DENO_CERT"];

const BEGIN: &str = "-----BEGIN CERTIFICATE-----";

const END: &str = "-----END CERTIFICATE-----";

// The certificate of the authority that signs for the hosts at which the
// gateway adds secrets, in the places where programs look for roots.
pub(crate) struct Trust {
    certificate: String,

    // The file with every root, for the variables.
    bundle: String,
}

impl Trust {
    // `state` keeps what changed in the image, for a commit.
    pub(crate) fn establish(
        root: &ApplicationRoot,
        state: impl AsFd,
        certificate: &str,
    ) -> Result<Self> {
        let certificate = format!("{}\n", certificate.trim());
        if certificates(&certificate).len() != 1 {
            return Err(Error::invalid(
                "the gateway's authority needs one certificate",
            ));
        }

        let mut trust = Self {
            certificate,
            bundle: format!("{DIRECTORY}/bundle.pem"),
        };
        root.write_file(&added(), trust.certificate.as_bytes(), None)?;
        trust.join_bundles(root, state)?;
        for (sign, path) in COPIES {
            if root.exists(sign) {
                offer(root, path, trust.certificate.as_bytes());
            }
        }

        if root.exists(CHROMIUM_POLICIES) {
            let policy = serde_json::to_vec(&serde_json::json!({
                "CACertificates": [body(&trust.certificate)],
            }))?;
            offer(root, CHROMIUM_POLICY, &policy);
        }
        Ok(trust)
    }

    pub(crate) fn covers(&self, certificate: &str) -> bool {
        self.certificate.trim() == certificate.trim()
    }

    // Points the programs that take their roots from a variable at them. One that
    // the image or the launch set keeps its roots, with the certificate added.
    pub(crate) fn configure(
        &self,
        root: &ApplicationRoot,
        env: &mut BTreeMap<String, String>,
    ) -> Result<()> {
        let replacing = REPLACING.map(|name| (name, self.bundle.clone()));
        let adding = ADDING.map(|name| (name, added()));
        for (name, path) in replacing.into_iter().chain(adding) {
            let path = match env.get(name) {
                Some(own) => self.join_own(root, name, own)?,
                None => Some(path),
            };
            if let Some(path) = path {
                env.insert(name.to_owned(), path);
            }
        }

        if java::is_installed(root, env) && !java::has_store(env) {
            let path = format!("{DIRECTORY}/java.jks");
            let bundle = read(root, &self.bundle).unwrap_or_default();
            root.write_file(&path, &java::store(&certificates(&bundle))?, None)?;
            java::use_store(env, &path);
        }
        Ok(())
    }

    // Appends the certificate to the image's bundles, or makes one if the image
    // has none that can change. The tools that replace a bundle rename a file over
    // it, so nothing may be mounted there.
    fn join_bundles(&mut self, root: &ApplicationRoot, state: impl AsFd) -> Result<()> {
        let mut record = Record::load(&state)?
            .filter(|record| record.certificate == self.certificate)
            .unwrap_or_else(|| Record::new(self.certificate.clone()));
        let mut joined = None;
        let mut roots = None;
        for path in BUNDLES {
            let Some(content) = read(root, path) else {
                continue;
            };
            if content.contains(self.certificate.trim_end()) {
                joined.get_or_insert(path);
                continue;
            }

            let real = root.real_path(path)?;
            if real.starts_with(NIX_STORE) {
                roots.get_or_insert(content);
                continue;
            }

            record.note(&real, content.as_bytes());
            record.save(&state)?;
            match root.append(path, &self.addition(&content)) {
                Ok(()) => {
                    joined.get_or_insert(path);
                }
                Err(error) => {
                    warn(path, &error);
                    roots.get_or_insert(content);
                }
            }
        }

        // The record also tells a commit what the image's own tool made later.
        record.save(&state)?;
        if let Some(path) = joined {
            path.clone_into(&mut self.bundle);
            return Ok(());
        }

        let mut content = roots.unwrap_or_else(mozilla);
        content.push_str(&self.addition(&content));
        root.write_file(&self.bundle, content.as_bytes(), None)
    }

    fn join_own(&self, root: &ApplicationRoot, name: &str, own: &str) -> Result<Option<String>> {
        let Some(mut content) = read(root, own) else {
            return Ok(None);
        };
        if content.contains(self.certificate.trim_end()) {
            return Ok(None);
        }

        content.push_str(&self.addition(&content));
        let path = format!("{DIRECTORY}/{name}.pem");
        root.write_file(&path, content.as_bytes(), None)?;
        Ok(Some(path))
    }

    fn addition(&self, content: &str) -> String {
        let separator = if content.is_empty() || content.ends_with('\n') {
            ""
        } else {
            "\n"
        };
        format!("{separator}{}", self.certificate)
    }
}

// An image that takes no such file still has the variables.
fn offer(root: &ApplicationRoot, path: &str, bytes: &[u8]) {
    if let Err(error) = root.write_file(path, bytes, None) {
        warn(path, &error);
    }
}

fn warn(path: &str, error: &Error) {
    diagnostic::warning!(
        "the gateway's certificate was not added to {path}: {}",
        error.report()
    );
}

fn added() -> String {
    format!("{DIRECTORY}/ca.pem")
}

// A bundle that can't be read, such as a directory, or that isn't text is left
// alone, like one that isn't there.
fn read(root: &ApplicationRoot, path: &str) -> Option<String> {
    if !path.starts_with('/') {
        return None;
    }

    let bytes = root
        .read(path, MAX_BUNDLE_BYTES)
        .inspect_err(|error| warn(path, error))
        .ok()??;
    String::from_utf8(bytes).ok()
}

fn body(certificate: &str) -> String {
    certificate
        .lines()
        .filter(|line| !line.starts_with("-----"))
        .collect()
}

// Programs skip what isn't a certificate in a bundle too.
fn certificates(bundle: &str) -> Vec<Vec<u8>> {
    bundle
        .split(BEGIN)
        .skip(1)
        .filter_map(|block| {
            let (text, _) = block.split_once(END)?;
            STANDARD.decode(body(text)).ok()
        })
        .collect()
}

fn mozilla() -> String {
    webpki_root_certs::TLS_SERVER_ROOT_CERTS
        .iter()
        .map(|root| encoding::pem("CERTIFICATE", root))
        .collect()
}

#[cfg(test)]
mod tests;
