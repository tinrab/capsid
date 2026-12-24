use std::{sync::Arc, time::Duration};

use capsid_model::time::UnixMillis;
use rcgen::{ExtendedKeyUsagePurpose, KeyPair, SanType};
use rustls::{
    ClientConfig, CommonState, ConfigBuilder, RootCertStore, ServerConfig, WantsVerifier,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer},
    server::{ClientCertVerifierBuilder, WebPkiClientVerifier},
};

use crate::{
    authority::issuer,
    cluster::{Identity, Info},
    error::{Error, Result},
    names::{LOCAL_CONTROLLER, controller_name},
    params,
    pem::{certificates, key, roots},
};

const SERVER_TTL: Duration = Duration::from_hours(90 * 24);

const HTTP_1: &[u8] = b"http/1.1";

#[derive(Clone, Copy)]
pub struct Credentials<'a> {
    pub certificate: &'a str,

    pub key: &'a str,
}

// A server's configuration with the cryptography and the TLS versions that
// every part of Capsid uses.
pub fn server_builder() -> Result<ConfigBuilder<ServerConfig, WantsVerifier>> {
    Ok(
        ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?,
    )
}

fn client_builder() -> Result<ConfigBuilder<ClientConfig, WantsVerifier>> {
    Ok(
        ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions()?,
    )
}

pub(crate) fn member_verifier(info: &Info) -> Result<ClientCertVerifierBuilder> {
    Ok(WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&info.ca_certificate)?),
        Arc::new(aws_lc_rs::default_provider()),
    ))
}

// A new certificate, with its key, for a server of this controller.
fn server_certificate(
    identity: &Identity,
    subject: &str,
    names: Vec<SanType>,
    now: UnixMillis,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let server_key = KeyPair::generate()?;
    let params = params::leaf(
        Some(subject),
        names,
        vec![ExtendedKeyUsagePurpose::ServerAuth],
        now,
        SERVER_TTL,
    )?;
    let certificate = params.signed_by(&server_key, &issuer(identity)?)?;
    Ok((
        vec![certificate.der().clone()],
        key(&server_key.serialize_pem())?,
    ))
}

pub fn node_server(
    info: &Info,
    certificate: &str,
    private_key: &str,
    protocols: Vec<Vec<u8>>,
) -> Result<ServerConfig> {
    // The protocol says whether a client needs a certificate, and is known only
    // after the handshake.
    let verifier = member_verifier(info)?.allow_unauthenticated().build()?;
    let mut config = server_builder()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certificates(certificate)?, key(private_key)?)?;
    config.alpn_protocols = protocols;
    Ok(config)
}

pub fn server(identity: &Identity, now: UnixMillis) -> Result<ServerConfig> {
    let mut names = vec![SanType::DnsName(LOCAL_CONTROLLER.try_into()?)];
    if let Some(endpoint) = identity.endpoint {
        names.push(SanType::IpAddress(endpoint.address().ip()));
    }

    let subject = format!("capsid-controller-{}", identity.node);
    let (chain, key) = server_certificate(identity, &subject, names, now)?;
    let verifier = member_verifier(&identity.info)?
        .allow_unauthenticated()
        .build()?;
    Ok(server_builder()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)?)
}

// The network API's server configuration: a certificate the cluster CA signs
// for the controller's API name, and no client certificates, since callers
// present tokens.
pub fn api_server(identity: &Identity, now: UnixMillis) -> Result<ServerConfig> {
    // Clients check this name whatever address serves the API.
    let names = vec![SanType::DnsName(controller_name(identity.node).try_into()?)];
    let subject = format!("capsid-api-{}", identity.node);
    let (chain, key) = server_certificate(identity, &subject, names, now)?;
    let mut config = server_builder()?
        .with_no_client_auth()
        .with_single_cert(chain, key)?;
    config.alpn_protocols = vec![HTTP_1.to_vec()];
    Ok(config)
}

// The certificate that the other end of a connection showed; `what` names
// the connection for the refusal.
pub fn peer_certificate<'a>(
    connection: &'a CommonState,
    what: &str,
) -> Result<&'a CertificateDer<'static>> {
    connection
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied(format!("{what} needs a client certificate")))
}

// A client of the network API that trusts only the cluster CA.
pub fn api_client(ca_certificate: &str) -> Result<ClientConfig> {
    http_client(roots(ca_certificate)?)
}

fn http_client(roots: RootCertStore) -> Result<ClientConfig> {
    let mut config = client_builder()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![HTTP_1.to_vec()];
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
    http_client(roots)
}

pub fn client(info: &Info, credentials: Option<Credentials<'_>>) -> Result<ClientConfig> {
    let builder = client_builder()?.with_root_certificates(roots(&info.ca_certificate)?);
    match credentials {
        Some(credentials) => Ok(builder.with_client_auth_cert(
            certificates(credentials.certificate)?,
            key(credentials.key)?,
        )?),
        None => Ok(builder.with_no_client_auth()),
    }
}
