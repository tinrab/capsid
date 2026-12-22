use std::{
    collections::BTreeSet,
    fmt::{self, Formatter},
    time::Duration,
};

use capsid_core::{len_u64, named_enum, units::KIB};
use serde::{Deserialize, Serialize};
use url::Url;

use crate::{
    Validate,
    error::{Error, Result},
    time::UnixMillis,
};

const MAX_URL_BYTES: usize = 2048;

const MAX_CONTACT_BYTES: usize = 254;

const MAX_KEY_ID_BYTES: usize = 256;

const MAX_HMAC_KEY_BYTES: usize = 256;

const MAX_ROOTS_BYTES: u64 = 64 * KIB;

// Names an edge's own directory may cover in its report.
pub const MAX_COVERED_NAMES: usize = 1024;

// The cluster's account with an ACME CA, as the operator sets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcmeSpec {
    // The directory URL, such as https://acme-v02.api.letsencrypt.org/directory.
    pub directory: String,

    // An email address the CA may write to about the certificates.
    pub contact: String,

    // The operator agrees to the CA's terms of service.
    pub agree_terms: bool,

    // An external account binding, which some CAs ask for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<Binding>,

    // Roots in PEM that the directory's HTTPS certificate chains to, for a
    // private CA; without them the system's roots count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub roots: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub key_id: String,

    // The HMAC key the CA gave, in base64url.
    pub hmac_key: String,
}

impl Validate for AcmeSpec {
    fn validate(&self) -> Result<()> {
        let valid_directory = self.directory.len() <= MAX_URL_BYTES
            && Url::parse(&self.directory).is_ok_and(|url| {
                url.scheme() == "https"
                    && url.host_str().is_some_and(|host| !host.is_empty())
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
            });
        if !valid_directory {
            return Err(Error::invalid(
                "an ACME directory is an HTTPS URL such as https://acme-v02.api.letsencrypt.org/directory",
            ));
        }

        let valid_contact = self.contact.len() <= MAX_CONTACT_BYTES
            && self.contact.split_once('@').is_some_and(|(user, domain)| {
                !user.is_empty() && domain.contains('.') && !domain.contains('@')
            })
            && !self
                .contact
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control() || byte == b',');
        if !valid_contact {
            return Err(Error::invalid(
                "an ACME contact is an email address such as ops@example.com",
            ));
        }

        if !self.agree_terms {
            return Err(Error::invalid(
                "the CA's terms of service must be agreed to, with --agree-terms",
            ));
        }

        if let Some(binding) = &self.binding {
            let base64url = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_';
            if binding.key_id.is_empty()
                || binding.key_id.len() > MAX_KEY_ID_BYTES
                || binding.key_id.bytes().any(|byte| byte.is_ascii_control())
                || binding.hmac_key.is_empty()
                || binding.hmac_key.len() > MAX_HMAC_KEY_BYTES
                || !binding.hmac_key.bytes().all(base64url)
            {
                return Err(Error::invalid(
                    "an external account binding has a key ID and an HMAC key in base64url",
                ));
            }
        }

        if let Some(roots) = &self.roots
            && (len_u64(roots.len()) > MAX_ROOTS_BYTES
                || !roots.contains("-----BEGIN CERTIFICATE-----"))
        {
            return Err(Error::invalid(format!(
                "ACME roots are certificates in PEM, at most {MAX_ROOTS_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

// The account as the API shows it, without its keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AcmeAccount {
    pub directory: String,

    pub contact: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding_key_id: Option<String>,

    pub roots: bool,

    // The CA knows the account.
    pub registered: bool,

    // Why the leader orders nothing, such as a sealed keyring or no edge
    // that takes ACME certificates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle: Option<String>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum CertificateState {
        // Never issued yet.
        Pending = "pending",
        Ready = "ready",
        // Issued, and due for renewal or failing to renew.
        Renewing = "renewing",
        // Never issued, and the last order failed.
        Failed = "failed",
    }
}

// When the CA suggests renewing a certificate, and when to ask it again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RenewalWindow {
    pub start: UnixMillis,

    pub end: UnixMillis,

    pub ask_again: Duration,
}

// The certificate of one host that edges serve.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub host: String,

    pub state: CertificateState,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub not_after: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renew_at: Option<UnixMillis>,

    // When the leader orders again after a failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_try_at: Option<UnixMillis>,

    #[serde(default)]
    pub failures: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,

    // When a route last had the host.
    pub used_at: UnixMillis,
}

// What an edge tells the leader about its TLS.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct EdgeTls {
    // It takes certificates from the leader.
    pub acme: bool,

    // The names its own directory has certificates for, such as
    // shop.example.com or *.example.com.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub covered: BTreeSet<String>,
}

impl EdgeTls {
    pub fn covers(&self, host: &str) -> bool {
        self.covered.contains(host)
            || host
                .split_once('.')
                .is_some_and(|(_, domain)| self.covered.contains(&format!("*.{domain}")))
    }
}

// A certificate and its key, as the leader hands them to an edge.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct IssuedCertificate {
    // The chain in PEM, leaf first.
    pub chain: String,

    // The private key in PKCS#8.
    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub key: Vec<u8>,
}

impl fmt::Debug for IssuedCertificate {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IssuedCertificate")
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> AcmeSpec {
        AcmeSpec {
            directory: "https://acme.example/directory".to_owned(),
            contact: "ops@example.com".to_owned(),
            agree_terms: true,
            binding: None,
            roots: None,
        }
    }

    #[test]
    fn test_acme_spec_validation() {
        assert!(spec().validate().is_ok());
        for broken in [
            AcmeSpec {
                directory: "http://acme.example/directory".to_owned(),
                ..spec()
            },
            AcmeSpec {
                contact: "ops".to_owned(),
                ..spec()
            },
            AcmeSpec {
                contact: "a@b.example, c@d.example".to_owned(),
                ..spec()
            },
            AcmeSpec {
                agree_terms: false,
                ..spec()
            },
            AcmeSpec {
                binding: Some(Binding {
                    key_id: "kid".to_owned(),
                    hmac_key: "not base64!".to_owned(),
                }),
                ..spec()
            },
            AcmeSpec {
                roots: Some("nothing".to_owned()),
                ..spec()
            },
        ] {
            assert!(broken.validate().is_err(), "{broken:?}");
        }
    }

    #[test]
    fn test_edge_tls_covers_names_and_one_label_wildcards() {
        let tls = EdgeTls {
            acme: true,
            covered: BTreeSet::from(["shop.example.com".to_owned(), "*.apps.example".to_owned()]),
        };
        assert!(tls.covers("shop.example.com"));
        assert!(tls.covers("a.apps.example"));
        assert!(!tls.covers("a.b.apps.example"));
        assert!(!tls.covers("apps.example"));
    }
}
