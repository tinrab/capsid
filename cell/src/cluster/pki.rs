//! Only the issuer chooses certificate identities and privileges.

use crate::versions;
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};
use std::{io, sync::Arc};

use super::{CERT_SECONDS, Certificate, Endpoint, Identity, Info, MemberInfo, Role, digest, now};
use crate::domain::{ClusterId, NodeId};

pub(super) fn bootstrap(node: NodeId, endpoint: Endpoint) -> io::Result<Identity> {
    let key = KeyPair::generate().map_err(io::Error::other)?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let current = time::OffsetDateTime::from_unix_timestamp(now()?).map_err(io::Error::other)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + time::Duration::days(365 * 5);
    let certificate = params.self_signed(&key).map_err(io::Error::other)?;
    Ok(Identity {
        info: Info {
            controllers: Vec::new(),
            version: versions::STATE,
            id: ClusterId::new(),
            controller_node: node,
            endpoint,
            ca_certificate: certificate.pem(),
            libp2p: None,
            control_transport: super::ControlTransport::Tcp,
            peer_directory: None,
        },
        ca_key: key.serialize_pem(),
    })
}

pub(super) fn issuer(identity: &Identity) -> io::Result<Issuer<'static, KeyPair>> {
    Issuer::from_ca_cert_pem(
        &identity.info.ca_certificate,
        KeyPair::from_pem(&identity.ca_key).map_err(io::Error::other)?,
    )
    .map_err(io::Error::other)
}

pub(super) fn csr(key: &KeyPair) -> io::Result<Vec<u8>> {
    Ok(CertificateParams::default()
        .serialize_request(key)
        .map_err(io::Error::other)?
        .der()
        .to_vec())
}

pub(super) fn sign(
    identity: &Identity,
    node: NodeId,
    role: Role,
    csr: &[u8],
    current: i64,
) -> io::Result<Certificate> {
    let mut request = CertificateSigningRequestParams::from_der(&csr.into()).map_err(|_| {
        io::Error::other("invalid certificate request or proof of private key possession")
    })?;
    let mut params = CertificateParams::default();
    let role_name = match role {
        Role::Worker => "worker",
        Role::Proxy => "proxy",
        Role::Controller => "controller",
    };
    params.subject_alt_names = vec![SanType::URI(
        format!("spiffe://cell/{}/{role_name}/{node}", identity.info.id)
            .try_into()
            .map_err(io::Error::other)?,
    )];
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, format!("cell-{role_name}-{node}"));
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params
        .extended_key_usages
        .push(ExtendedKeyUsagePurpose::ServerAuth);
    let name = match role {
        Role::Worker => worker_name(node),
        Role::Proxy => proxy_name(node),
        Role::Controller => controller_name(node),
    };
    params
        .subject_alt_names
        .push(SanType::DnsName(name.try_into().map_err(io::Error::other)?));
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = time::OffsetDateTime::from_unix_timestamp(current).map_err(io::Error::other)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + time::Duration::seconds(CERT_SECONDS);
    request.params = params;
    let certificate = request
        .signed_by(&issuer(identity)?)
        .map_err(io::Error::other)?;
    Ok(Certificate {
        member: MemberInfo {
            cluster: identity.info.id,
            node,
            role,
            expires_at: (current + time::Duration::seconds(CERT_SECONDS)).unix_timestamp(),
            certificate_sha256: digest(certificate.der()),
        },
        certificate: certificate.pem(),
    })
}

pub(super) fn certificates(pem: &str) -> io::Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_slice_iter(pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)
}
pub(super) fn roots(pem: &str) -> io::Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(pem)? {
        roots.add(certificate).map_err(io::Error::other)?;
    }
    Ok(roots)
}
pub(super) fn key(pem: &str) -> io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_slice(pem.as_bytes()).map_err(io::Error::other)
}

pub(super) fn worker_name(node: NodeId) -> String {
    format!("worker-{node}.cell.invalid")
}

pub(super) fn proxy_name(node: NodeId) -> String {
    format!("proxy-{node}.cell.invalid")
}

pub(super) fn controller_name(node: NodeId) -> String {
    format!("controller-{node}.cell.invalid")
}

pub(super) fn node_server(
    info: &Info,
    certificate: &str,
    private_key: &str,
    protocols: Vec<Vec<u8>>,
) -> io::Result<rustls::ServerConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&info.ca_certificate)?),
        Arc::clone(&provider),
    )
    .build()
    .map_err(io::Error::other)?;
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certificates(certificate)?, key(private_key)?)
        .map_err(io::Error::other)?;
    config.alpn_protocols = protocols;
    Ok(config)
}

pub(super) fn server(identity: &Identity) -> io::Result<rustls::ServerConfig> {
    let key = KeyPair::generate().map_err(io::Error::other)?;
    let mut params = CertificateParams::default();
    params.subject_alt_names = vec![SanType::IpAddress(identity.info.endpoint.0.ip())];
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(
        DnType::CommonName,
        format!("cell-controller-{}", identity.info.controller_node),
    );
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = time::OffsetDateTime::from_unix_timestamp(now()?).map_err(io::Error::other)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + time::Duration::days(90);
    let certificate = params
        .signed_by(&key, &issuer(identity)?)
        .map_err(io::Error::other)?;
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&identity.info.ca_certificate)?),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .allow_unauthenticated()
    .build()
    .map_err(io::Error::other)?;
    rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(io::Error::other)?
    .with_client_cert_verifier(verifier)
    .with_single_cert(
        vec![certificate.der().clone()],
        self::key(&key.serialize_pem())?,
    )
    .map_err(io::Error::other)
}

pub(super) fn client(
    info: &Info,
    credentials: Option<(&str, &str)>,
) -> io::Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(io::Error::other)?
    .with_root_certificates(roots(&info.ca_certificate)?);
    match credentials {
        Some((certificate, pem_key)) => builder
            .with_client_auth_cert(certificates(certificate)?, key(pem_key)?)
            .map_err(io::Error::other),
        None => Ok(builder.with_no_client_auth()),
    }
}
