use capsid_core::testing::Result;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PKCS_ECDSA_P256_SHA256,
};
use rustls::pki_types::CertificateSigningRequestDer;
use x509_parser::{extensions::ParsedExtension, oid_registry::Oid};

use super::*;

// id-pe-acmeIdentifier, RFC 8737.
const ACME_IDENTIFIER: &[u64] = &[1, 3, 6, 1, 5, 5, 7, 1, 31];

fn chain(names: &[&str], authority_key: bool) -> Result<String> {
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
    params.use_authority_key_identifier_extension = authority_key;
    let leaf = params.signed_by(&key, &issuer)?;
    Ok(format!("{}{}", leaf.pem(), ca.pem()))
}

#[test]
fn test_issued_reads_names_times_and_renewal_id() -> Result<()> {
    let found = issued(&chain(&["Shop.Example.com", "www.shop.example.com"], true)?)?;
    assert_eq!(found.names, ["shop.example.com", "www.shop.example.com"]);
    assert!(found.not_before < found.not_after);
    let renewal_id = found.renewal_id.ok_or("no renewal id")?;
    let (key, serial) = renewal_id.split_once('.').ok_or("no separator")?;
    assert!(!key.is_empty() && !serial.is_empty());
    assert!(!renewal_id.contains('='));
    Ok(())
}

#[test]
fn test_issued_without_authority_key_has_no_renewal_id() -> Result<()> {
    assert_eq!(issued(&chain(&["a.example.com"], false)?)?.renewal_id, None);
    Ok(())
}

#[test]
fn test_issued_refuses_an_empty_chain() {
    assert!(issued("").is_err());
}

#[test]
fn test_signing_request_names_the_host() -> Result<()> {
    let key = generate_key()?;
    let request = signing_request(&key, "shop.example.com")?;
    let parsed =
        CertificateSigningRequestParams::from_der(&CertificateSigningRequestDer::from(request))?;
    assert_eq!(
        parsed.params.subject_alt_names,
        [rcgen::SanType::DnsName("shop.example.com".try_into()?)]
    );
    Ok(())
}

#[test]
fn test_challenge_certificate_carries_the_digest() -> Result<()> {
    let digest = [7_u8; 32];
    let (certificate, _) = challenge_certificate("shop.example.com", &digest)?;
    let (_, parsed) = x509_parser::parse_x509_certificate(certificate.as_ref())?;
    let oid = Oid::from(ACME_IDENTIFIER).map_err(|_| "bad oid")?;
    let extension = parsed
        .iter_extensions()
        .find(|extension| extension.oid == oid)
        .ok_or("no acmeIdentifier")?;
    assert!(extension.critical);
    // An OCTET STRING of 32 bytes.
    assert_eq!(extension.value[..2], [0x04, 0x20]);
    assert_eq!(extension.value[2..], digest);
    let names = parsed
        .iter_extensions()
        .find_map(|extension| match extension.parsed_extension() {
            ParsedExtension::SubjectAlternativeName(names) => Some(names.general_names.len()),
            _ => None,
        });
    assert_eq!(names, Some(1));
    Ok(())
}

#[test]
fn test_challenge_certificate_refuses_a_short_digest() {
    assert!(challenge_certificate("shop.example.com", &[1_u8; 16]).is_err());
}
