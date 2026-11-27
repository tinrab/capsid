use std::sync::Arc;

use cell_model::time::UnixMillis;
use rcgen::{
    CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, KeyPair,
    KeyUsagePurpose, SanType,
};
use rustls::{ClientConfig, ServerConfig, crypto::aws_lc_rs, server::WebPkiClientVerifier};

use crate::{
    authority::{certificate_time, issuer},
    cluster::{Identity, Info},
    error::Result,
    pem::{certificates, key, roots},
};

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
    params.subject_alt_names = vec![SanType::IpAddress(identity.endpoint.address().ip())];
    params.distinguished_name = DistinguishedName::new();
    params.distinguished_name.push(
        DnType::CommonName,
        format!("cell-controller-{}", identity.node),
    );
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = certificate_time(current)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + time::Duration::days(90);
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
