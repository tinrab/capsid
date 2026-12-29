use std::sync::Arc;

use rustls::{
    ClientConfig, CommonState, ConfigBuilder, RootCertStore, ServerConfig, WantsVerifier,
    crypto::aws_lc_rs,
    pki_types::CertificateDer,
    server::{ClientCertVerifierBuilder, WebPkiClientVerifier},
};

use crate::{
    cluster::Info,
    error::{Error, Result},
    pem::{certificates, key, roots},
    voucher::Signatory,
};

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

// The configuration of a controller's cluster listener, which follows the
// renewal of the controller's certificate.
pub fn server(info: &Info, controller: Arc<Signatory>) -> Result<ServerConfig> {
    let verifier = member_verifier(info)?.allow_unauthenticated().build()?;
    Ok(server_builder()?
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(controller))
}

// The network API's server configuration. It asks for no client certificates,
// since callers present tokens.
pub fn api_server(controller: Arc<Signatory>) -> Result<ServerConfig> {
    let mut config = server_builder()?
        .with_no_client_auth()
        .with_cert_resolver(controller);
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
