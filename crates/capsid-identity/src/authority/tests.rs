use std::{net::SocketAddr, sync::Arc};

use capsid_core::testing::Result;
use rcgen::{BasicConstraints, IsCa, KeyUsagePurpose};
use rustls::{crypto::aws_lc_rs, pki_types::UnixTime, server::WebPkiClientVerifier};

use super::*;
use crate::{
    CERT_TTL,
    inspection::{SubjectName, inspect, member_node, serves_worker_name},
    names::{proxy_name, worker_name},
    pem::certificates,
};

const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

fn cluster() -> Result<(Identity, CertificateAuthority)> {
    let endpoint = Endpoint::try_from("10.0.0.10:7000".parse::<SocketAddr>()?)?;
    Ok(bootstrap(NodeId::new(), Some(endpoint), NOW)?)
}

#[test]
fn test_a_signed_worker_certificate_serves_only_its_own_name() -> Result {
    let (identity, authority) = cluster()?;
    let node = NodeId::new();
    let request = SigningRequest::generate()?;
    let certificate = authority.sign(node, Role::Worker, &request.csr, NOW, CERT_TTL)?;
    assert_eq!(certificate.member.node, node);
    assert_eq!(certificate.member.cluster, identity.info.id);
    assert_eq!(certificate.member.expires_at, NOW + CERT_TTL);
    assert!(serves_worker_name(&certificate.certificate, node)?);
    assert!(!serves_worker_name(
        &certificate.certificate,
        NodeId::new()
    )?);
    let proxy = authority.sign(node, Role::Proxy, &request.csr, NOW, CERT_TTL)?;
    assert!(!serves_worker_name(&proxy.certificate, node)?);
    let der = certificates(&proxy.certificate)?;
    assert_eq!(
        inspect(der[0].as_ref())?.names,
        [
            SubjectName::Uri(member_uri(identity.info.id, Role::Proxy, node)),
            SubjectName::Dns(proxy_name(node)),
        ]
    );
    assert_eq!(
        member_node(identity.info.id, Role::Proxy, der[0].as_ref())?,
        node
    );
    assert!(member_node(identity.info.id, Role::Controller, der[0].as_ref()).is_err());
    Ok(())
}

#[test]
fn test_issuer_overrides_csr_privileges_and_expired_certificates_fail_crypto_verification() -> Result
{
    let (identity, authority) = bootstrap(NodeId::new(), None, UnixMillis::now())?;
    let node = NodeId::new();
    let key = KeyPair::generate()?;
    let mut parameters = CertificateParams::default();
    parameters.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    parameters.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    parameters.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    parameters.subject_alt_names = vec![SanType::URI(
        "spiffe://capsid/attacker/controller/root".try_into()?,
    )];
    let csr = parameters.serialize_request(&key)?.der().to_vec();
    let certificate = authority.sign(node, Role::Worker, &csr, UnixMillis::now(), CERT_TTL)?;
    let der = certificates(&certificate.certificate)?;
    let parsed = inspect(der[0].as_ref())?;
    assert!(!parsed.is_ca);
    assert!(parsed.client_auth && parsed.server_auth);
    assert_eq!(
        parsed.names,
        [
            SubjectName::Uri(format!(
                "spiffe://capsid/{}/worker/{node}",
                identity.info.id
            )),
            SubjectName::Dns(worker_name(node)),
        ]
    );
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates(&identity.info.ca_certificate)?[0].clone())?;
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::new(aws_lc_rs::default_provider()),
    )
    .build()?;
    verifier.verify_client_cert(&der[0], &[], UnixTime::now())?;
    let expired = authority.sign(
        node,
        Role::Worker,
        &csr,
        UnixMillis::now() - 3 * CERT_TTL,
        CERT_TTL,
    )?;
    assert!(
        verifier
            .verify_client_cert(
                &certificates(&expired.certificate)?[0],
                &[],
                UnixTime::now()
            )
            .is_err()
    );
    Ok(())
}
