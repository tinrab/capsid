use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use capsid_model::time::UnixMillis;
use rcgen::{CertificateParams, CustomExtension, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use x509_parser::extensions::{GeneralName, ParsedExtension};
use zeroize::Zeroizing;

#[cfg(any(test, feature = "testing"))]
use crate::authority::certificate_time;
use crate::{
    authority::unix_millis,
    error::{Error, Result},
    pem::leaf,
};

// The SHA-256 digest of a key authorization, which a TLS-ALPN-01 certificate
// carries.
const DIGEST_BYTES: usize = 32;

// What a CA issued: when it holds, and how its renewal information names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Issued {
    pub not_before: UnixMillis,

    pub not_after: UnixMillis,

    // The ARI identifier, from the authority key identifier and the serial;
    // a certificate without an authority key identifier has none.
    pub renewal_id: Option<String>,

    pub names: Vec<String>,
}

// A P-256 key for one certificate, in PKCS#8.
pub fn generate_key() -> Result<Zeroizing<Vec<u8>>> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    Ok(Zeroizing::new(key.serialize_der()))
}

// A certificate signing request for `host`, signed by `key`, in DER.
pub fn signing_request(key: &[u8], host: &str) -> Result<Vec<u8>> {
    let key = KeyPair::try_from(key)?;
    let request = CertificateParams::new(vec![host.to_owned()])?.serialize_request(&key)?;
    Ok(request.der().to_vec())
}

// The certificate that answers a TLS-ALPN-01 challenge for `host`, with a key
// of its own: it names the host and carries `digest`, the SHA-256 of the key
// authorization.
pub fn challenge_certificate(
    host: &str,
    digest: &[u8],
) -> Result<(CertificateDer<'static>, PrivateKeyDer<'static>)> {
    if digest.len() != DIGEST_BYTES {
        return Err(Error::invalid("a key authorization digest has 32 bytes"));
    }

    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::new(vec![host.to_owned()])?;
    params.custom_extensions = vec![CustomExtension::new_acme_identifier(digest)];
    let certificate = params.self_signed(&key)?;
    let key = PrivatePkcs8KeyDer::from(key.serialize_der());
    Ok((certificate.der().clone(), PrivateKeyDer::Pkcs8(key)))
}

// What the leaf of a PEM chain says about itself.
pub fn issued(chain: &str) -> Result<Issued> {
    let leaf = leaf(chain)?;
    let (_, certificate) = x509_parser::parse_x509_certificate(leaf.as_ref())
        .map_err(|_| Error::invalid("certificate is not valid X.509"))?;
    let authority_key =
        certificate
            .iter_extensions()
            .find_map(|extension| match extension.parsed_extension() {
                ParsedExtension::AuthorityKeyIdentifier(identifier) => {
                    identifier.key_identifier.as_ref().map(|key| key.0)
                }
                _ => None,
            });
    let renewal_id = authority_key.map(|key| {
        format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(key),
            URL_SAFE_NO_PAD.encode(certificate.tbs_certificate.raw_serial())
        )
    });
    let names = certificate
        .subject_alternative_name()
        .map_err(|_| Error::invalid("certificate has invalid names"))?
        .map_or_default(|names| {
            names
                .value
                .general_names
                .iter()
                .filter_map(|name| match name {
                    GeneralName::DNSName(dns) => Some(dns.to_ascii_lowercase()),
                    _ => None,
                })
                .collect()
        });
    let validity = certificate.validity();
    Ok(Issued {
        not_before: unix_millis(validity.not_before.to_datetime())?,
        not_after: unix_millis(validity.not_after.to_datetime())?,
        renewal_id,
        names,
    })
}

// A chain for `names` that a throwaway CA signed, valid from `now` for
// `lifetime_secs`, and its key in PKCS#8, for tests of what keeps
// certificates.
#[cfg(any(test, feature = "testing"))]
pub fn test_chain(
    names: &[&str],
    now: UnixMillis,
    lifetime_secs: i64,
) -> Result<(String, Zeroizing<Vec<u8>>)> {
    use rcgen::{BasicConstraints, IsCa, Issuer, KeyUsagePurpose};

    let authority = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let ca = params.self_signed(&authority)?;
    let issuer = Issuer::from_ca_cert_der(ca.der(), authority)?;
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let mut params = CertificateParams::new(
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>(),
    )?;
    params.use_authority_key_identifier_extension = true;
    params.not_before = certificate_time(now)?;
    params.not_after = params.not_before + time::Duration::seconds(lifetime_secs);
    let leaf = params.signed_by(&key, &issuer)?;
    Ok((
        format!("{}{}", leaf.pem(), ca.pem()),
        Zeroizing::new(key.serialize_der()),
    ))
}

// A PKCS#8 key in PEM, for tests that write key files.
#[cfg(any(test, feature = "testing"))]
pub fn test_key_pem(key: &[u8]) -> Result<String> {
    Ok(KeyPair::try_from(key)?.serialize_pem())
}

#[cfg(test)]
mod tests;
