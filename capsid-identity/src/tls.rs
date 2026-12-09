use std::sync::Arc;

use capsid_model::time::UnixMillis;
use rcgen::{
    CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, KeyPair,
    KeyUsagePurpose, SanType,
};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig, crypto::aws_lc_rs, server::WebPkiClientVerifier,
};

use crate::{
    authority::{CLOCK_SKEW, certificate_time, issuer},
    cluster::{Identity, Info},
    error::{Error, Result},
    names::{LOCAL_CONTROLLER, controller_name},
    pem::{certificates, key, roots},
};

const SERVER_TTL: time::Duration = time::Duration::days(90);

#[derive(Clone, Copy)]
pub struct Credentials<'a> {
    pub certificate: &'a str,
    pub key: &'a str,
}

pub fn node_server(
    info: &Info,
    certificate: &str,
    private_key: &str,
    protocols: Vec<Vec<u8>>,
) -> Result<ServerConfig> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&info.ca_certificate)?),
        Arc::clone(&provider),
    )
    .build()?;
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certificates(certificate)?, key(private_key)?)?;
    config.alpn_protocols = protocols;
    Ok(config)
}

pub fn server(identity: &Identity, current: UnixMillis) -> Result<ServerConfig> {
    let server_key = KeyPair::generate()?;
    let mut params = CertificateParams::default();
    params.subject_alt_names = vec![SanType::DnsName(LOCAL_CONTROLLER.try_into()?)];
    if let Some(endpoint) = identity.endpoint {
        params
            .subject_alt_names
            .push(SanType::IpAddress(endpoint.address().ip()));
    }

    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(
        DnType::CommonName,
        format!("capsid-controller-{}", identity.node),
    );
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = certificate_time(current)?;
    params.not_before = current - CLOCK_SKEW;
    params.not_after = current + SERVER_TTL;
    let certificate = params.signed_by(&server_key, &issuer(identity)?)?;
    let verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&identity.info.ca_certificate)?),
        Arc::new(aws_lc_rs::default_provider()),
    )
    .allow_unauthenticated()
    .build()?;
    Ok(
        ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![certificate.der().clone()],
                key(&server_key.serialize_pem())?,
            )?,
    )
}

// The network API's server configuration: a certificate the cluster CA signs
// for the controller's API name, and no client certificates, since callers
// present tokens.
pub fn api_server(identity: &Identity, current: UnixMillis) -> Result<ServerConfig> {
    let server_key = KeyPair::generate()?;
    let mut params = CertificateParams::default();
    // Clients check this name whatever address serves the API.
    params.subject_alt_names = vec![SanType::DnsName(controller_name(identity.node).try_into()?)];
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, format!("capsid-api-{}", identity.node));
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = certificate_time(current)?;
    params.not_before = current - CLOCK_SKEW;
    params.not_after = current + SERVER_TTL;
    let certificate = params.signed_by(&server_key, &issuer(identity)?)?;
    let mut config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            key(&server_key.serialize_pem())?,
        )?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

// A client of the network API that trusts only the cluster CA.
pub fn api_client(ca_certificate: &str) -> Result<ClientConfig> {
    let mut config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots(ca_certificate)?)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

// A client of HTTPS servers outside the cluster, trusting the host's roots.
pub fn public_client() -> Result<ClientConfig> {
    let mut roots = RootCertStore::empty();
    for certificate in rustls_native_certs::load_native_certs().certs {
        roots
            .add(certificate)
            .map_err(|error| Error::invalid("invalid host TLS trust root").with_source(error))?;
    }

    if roots.is_empty() {
        return Err(Error::unsupported("the host has no TLS trust roots"));
    }

    let mut config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

pub fn client(info: &Info, credentials: Option<Credentials<'_>>) -> Result<ClientConfig> {
    let builder = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots(&info.ca_certificate)?);
    match credentials {
        Some(credentials) => Ok(builder.with_client_auth_cert(
            certificates(credentials.certificate)?,
            key(credentials.key)?,
        )?),
        None => Ok(builder.with_no_client_auth()),
    }
}
