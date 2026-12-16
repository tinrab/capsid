use capsid_core::units::SECOND_MS;
use capsid_model::time::UnixMillis;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, GeneralSubtree, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    NameConstraints, PKCS_ECDSA_P256_SHA256, SanType,
};
use zeroize::Zeroizing;

use crate::{
    authority::{CLOCK_SKEW, certificate_time, unix_millis},
    error::{Error, Result},
};

const ROOT_TTL: time::Duration = time::Duration::days(3_650);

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
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::CrlSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let mut subject = DistinguishedName::new();
    subject.push(DnType::CommonName, format!("Capsid CA {name}"));
    params.distinguished_name = subject;
    params.name_constraints = Some(NameConstraints {
        permitted_subtrees: domains
            .iter()
            .map(|domain| GeneralSubtree::DnsName(domain.clone()))
            .collect(),
        excluded_subtrees: Vec::new(),
    });
    let start = certificate_time(now)?;
    params.not_before = start - CLOCK_SKEW;
    params.not_after = start + ROOT_TTL;
    let expires_at = unix_millis(params.not_after)?;
    let certificate = params.self_signed(&key)?;
    Ok(Root {
        certificate: certificate.pem(),
        key: Zeroizing::new(key.serialize_der()),
        expires_at,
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

    pub lifetime_ms: u64,

    pub now: UnixMillis,
}

fn leaf_params(spec: &LeafSpec<'_>) -> Result<CertificateParams> {
    let mut params = CertificateParams::default();
    params.subject_alt_names = spec
        .names
        .iter()
        .map(|name| Ok(SanType::DnsName(name.as_str().try_into()?)))
        .collect::<Result<_>>()?;
    let mut subject = DistinguishedName::new();
    if let Some(first) = spec.names.first() {
        subject.push(DnType::CommonName, first.as_str());
    }

    params.distinguished_name = subject;
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let start = certificate_time(spec.now)?;
    let lifetime = i64::try_from(spec.lifetime_ms / SECOND_MS)
        .map_err(|error| Error::out_of_range("the certificate lifetime").with_source(error))?;
    params.not_before = start - CLOCK_SKEW;
    params.not_after = start + time::Duration::seconds(lifetime);
    Ok(params)
}

fn issuer<'a>(root: &'a str, key: &[u8]) -> Result<Issuer<'a, KeyPair>> {
    Ok(Issuer::from_ca_cert_pem(root, KeyPair::try_from(key)?)?)
}

// A leaf with a new key, signed by the root `root` with key `key`.
pub fn issue(root: &str, key: &[u8], spec: &LeafSpec<'_>) -> Result<Leaf> {
    let params = leaf_params(spec)?;
    let expires_at = unix_millis(params.not_after)?;
    let leaf_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let certificate = params.signed_by(&leaf_key, &issuer(root, key)?)?;
    Ok(Leaf {
        certificate: certificate.pem(),
        key: Some(Zeroizing::new(leaf_key.serialize_pem())),
        expires_at,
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
    request.params = leaf_params(spec)?;
    let expires_at = unix_millis(request.params.not_after)?;
    let certificate = request.signed_by(&issuer(root, key)?)?;
    Ok(Leaf {
        certificate: certificate.pem(),
        key: None,
        expires_at,
    })
}

// A certificate signing request in PEM for `names`, with a new key, for
// tests of what signs requests.
#[cfg(any(test, feature = "testing"))]
pub fn test_request(names: &[&str]) -> Result<String> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    Ok(CertificateParams::new(names)?
        .serialize_request(&key)?
        .pem()?)
}

#[cfg(test)]
mod tests;
