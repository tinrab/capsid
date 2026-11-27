use cell_model::time::UnixMillis;

use super::*;

#[test]
fn test_issuer_overrides_csr_privileges_and_expired_certificates_fail_crypto_verification() -> Result
{
    use rustls::{pki_types::UnixTime, server::WebPkiClientVerifier};
    let identity = bootstrap(NodeId::new(), endpoint()?)?;
    let node = NodeId::new();
    let key = KeyPair::generate()?;
    let mut parameters = rcgen::CertificateParams::default();
    parameters.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    parameters.key_usages = vec![rcgen::KeyUsagePurpose::KeyCertSign];
    parameters.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
    parameters.subject_alt_names = vec![rcgen::SanType::URI(
        "spiffe://cell/attacker/controller/root".try_into()?,
    )];
    let csr = parameters.serialize_request(&key)?.der().to_vec();
    let certificate = pki::sign(&identity, node, Role::Worker, &csr, UnixMillis::now())?;
    let der = pki::certificates(&certificate.certificate)?;
    let (_, parsed) = x509_parser::parse_x509_certificate(der[0].as_ref())
        .map_err(|_| "certificate parsing failed")?;
    assert!(!parsed.is_ca());
    let usage = parsed.extended_key_usage()?.ok_or("missing usage")?;
    assert!(usage.value.client_auth && usage.value.server_auth);
    let names = parsed
        .subject_alternative_name()?
        .ok_or("missing identity")?;
    assert_eq!(names.value.general_names.len(), 2);
    assert_eq!(
        names.value.general_names[1],
        x509_parser::extensions::GeneralName::DNSName(&pki::worker_name(node))
    );
    assert_eq!(
        names.value.general_names[0],
        x509_parser::extensions::GeneralName::URI(&format!(
            "spiffe://cell/{}/worker/{node}",
            identity.info.id
        ))
    );
    let mut roots = rustls::RootCertStore::empty();
    roots.add(pki::certificates(&identity.info.ca_certificate)?[0].clone())?;
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .build()?;
    verifier.verify_client_cert(&der[0], &[], UnixTime::now())?;
    let expired = pki::sign(
        &identity,
        node,
        Role::Worker,
        &csr,
        UnixMillis::now() - 3 * CERT_TTL,
    )?;
    assert!(
        verifier
            .verify_client_cert(
                &pki::certificates(&expired.certificate)?[0],
                &[],
                UnixTime::now()
            )
            .is_err()
    );
    Ok(())
}
