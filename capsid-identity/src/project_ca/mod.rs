use std::time::Duration;

use capsid_model::time::UnixMillis;
use rcgen::{
    CertificateParams, CertificateSigningRequestParams, ExtendedKeyUsagePurpose, GeneralSubtree,
    KeyPair, NameConstraints, PKCS_ECDSA_P256_SHA256, SanType,
};
use zeroize::Zeroizing;

use crate::{
    error::{Error, Result},
    params::{self, issuer, whole_seconds},
};

const ROOT_TTL: Duration = Duration::from_hours(3_650 * 24);

// A project's TLS root: its certificate in PEM, and its key in PKCS#8 DER.
pub struct Root {
    pub certificate: String,

    pub key: Zeroizing<Vec<u8>>,

    pub expires_at: UnixMillis,
}

// A self-signed P-256 root named `name` whose name constraints permit only
// `domains` and the names under them, so a client that checks them refuses
// any other name even from a stolen key.
pub fn generate_root(name: &str, domains: &[String], now: UnixMillis) -> Result<Root> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = params::authority(&format!("Capsid CA {name}"), now, ROOT_TTL)?;
    params.name_constraints = Some(NameConstraints {
        permitted_subtrees: domains
            .iter()
            .map(|domain| GeneralSubtree::DnsName(domain.clone()))
            .collect(),
        excluded_subtrees: Vec::new(),
    });
    let certificate = params.self_signed(&key)?;
    Ok(Root {
        certificate: certificate.pem(),
        key: Zeroizing::new(key.serialize_der()),
        expires_at: whole_seconds(now + ROOT_TTL),
    })
}

// A leaf for server and client TLS. `key` is in PEM, and only when the
// leaf's key was made here rather than sent in a request.
pub struct Leaf {
    pub certificate: String,

    pub key: Option<Zeroizing<String>>,

    pub expires_at: UnixMillis,
}

// What a leaf is for: its DNS names and lifetime. The caller has checked
// the names against the authority's domains.
pub struct LeafSpec<'a> {
    pub names: &'a [String],

    pub ttl: Duration,

    pub now: UnixMillis,
}

impl LeafSpec<'_> {
    fn params(&self) -> Result<CertificateParams> {
        let names = self
            .names
            .iter()
            .map(|name| Ok(SanType::DnsName(name.as_str().try_into()?)))
            .collect::<Result<_>>()?;
        params::leaf(
            self.names.first().map(String::as_str),
            names,
            vec![
                ExtendedKeyUsagePurpose::ServerAuth,
                ExtendedKeyUsagePurpose::ClientAuth,
            ],
            self.now,
            self.ttl,
        )
    }
}

// A leaf with a new key, signed by the root `root` with key `key`.
pub fn issue(root: &str, key: &[u8], spec: &LeafSpec<'_>) -> Result<Leaf> {
    let leaf_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let certificate = spec.params()?.signed_by(&leaf_key, &issuer(root, key)?)?;
    Ok(Leaf {
        certificate: certificate.pem(),
        key: Some(Zeroizing::new(leaf_key.serialize_pem())),
        expires_at: whole_seconds(spec.now + spec.ttl),
    })
}

// The DNS names a certificate signing request in PEM asks for.
pub fn requested_names(csr: &str) -> Result<Vec<String>> {
    let request = CertificateSigningRequestParams::from_pem(csr)?;
    request
        .params
        .subject_alt_names
        .iter()
        .map(|name| match name {
            SanType::DnsName(name) => Ok(name.as_str().to_owned()),
            _ => Err(Error::invalid(
                "a certificate request may name only DNS names",
            )),
        })
        .collect()
}

// A leaf for the key of the certificate signing request `csr`, whose key
// never leaves its owner. Only the names in `spec` go into it, whatever
// else the request asks for.
pub fn sign_request(root: &str, key: &[u8], csr: &str, spec: &LeafSpec<'_>) -> Result<Leaf> {
    let mut request = CertificateSigningRequestParams::from_pem(csr)?;
    request.params = spec.params()?;
    let certificate = request.signed_by(&issuer(root, key)?)?;
    Ok(Leaf {
        certificate: certificate.pem(),
        key: None,
        expires_at: whole_seconds(spec.now + spec.ttl),
    })
}

#[cfg(test)]
mod tests;
