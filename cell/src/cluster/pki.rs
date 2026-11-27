use std::{fmt::Display, str::FromStr, sync::Arc};

use cell_model::{
    Category, ClusterId, NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::{
    RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsConnector, client::TlsStream};
use x509_parser::extensions::GeneralName;

use super::{CERT_TTL, Certificate, Identity, Info, MemberInfo, PeerDigest};
use crate::versions;

pub(crate) type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("certificate")]
    Issue(#[from] rcgen::Error),

    #[error("TLS configuration")]
    Tls(#[from] rustls::Error),

    #[error("PEM")]
    Pem(#[from] rustls::pki_types::pem::Error),

    #[error("client verifier")]
    Verifier(#[from] rustls::server::VerifierBuilderError),

    #[error("certificate validity")]
    Validity(#[from] time::error::ComponentRange),

    #[error("invalid certificate request or proof of private key possession")]
    Request,

    #[error("server name")]
    ServerName(#[from] rustls::pki_types::InvalidDnsNameError),

    #[error("{0}")]
    Invalid(&'static str),

    #[error("noncanonical {0} grant")]
    Noncanonical(&'static str),
}

impl From<rcgen::Error> for crate::error::Error {
    fn from(error: rcgen::Error) -> Self {
        Error::from(error).into()
    }
}

impl From<Error> for crate::error::Error {
    fn from(error: Error) -> Self {
        let category = match error {
            Error::Request => Category::InvalidInput,
            Error::Invalid(_) | Error::Noncanonical(_) => Category::PermissionDenied,
            _ => Category::Internal,
        };
        Self::new(category, "cluster certificate authority").with_source(error)
    }
}

pub(crate) fn bootstrap(node: NodeId, endpoint: Endpoint, current: UnixMillis) -> Result<Identity> {
    let key = KeyPair::generate()?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let current = certificate_time(current)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + time::Duration::days(365 * 5);
    let certificate = params.self_signed(&key)?;
    Ok(Identity {
        info: Info {
            controllers: vec![endpoint],
            version: versions::STATE_RECORD,
            id: ClusterId::new(),
            ca_certificate: certificate.pem(),
            libp2p: None,
            control_transport: super::ControlTransport::Tcp,
            peer_directory: None,
        },
        ca_key: key.serialize_pem(),
        node,
        endpoint,
    })
}

pub(crate) fn issuer(identity: &Identity) -> Result<Issuer<'static, KeyPair>> {
    Ok(Issuer::from_ca_cert_pem(
        &identity.info.ca_certificate,
        KeyPair::from_pem(&identity.ca_key)?,
    )?)
}

pub(crate) fn csr(key: &KeyPair) -> Result<Vec<u8>> {
    Ok(CertificateParams::default()
        .serialize_request(key)?
        .der()
        .to_vec())
}

pub(crate) fn sign(
    identity: &Identity,
    node: NodeId,
    role: Role,
    csr: &[u8],
    current: UnixMillis,
) -> Result<Certificate> {
    let mut request =
        CertificateSigningRequestParams::from_der(&csr.into()).map_err(|_| Error::Request)?;
    let mut params = CertificateParams::default();
    let role_name = role.as_str();
    params.subject_alt_names = vec![SanType::URI(
        format!("spiffe://cell/{}/{role_name}/{node}", identity.info.id).try_into()?,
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
        .push(SanType::DnsName(name.try_into()?));
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = certificate_time(current)?;
    params.not_before = current - time::Duration::minutes(5);
    params.not_after = current + CERT_TTL;
    let expires_at = unix_millis(params.not_after);
    request.params = params;
    let certificate = request.signed_by(&issuer(identity)?)?;
    Ok(Certificate {
        member: MemberInfo {
            cluster: identity.info.id,
            node,
            role,
            expires_at,
            certificate_sha256: PeerDigest::of(certificate.der()),
        },
        certificate: certificate.pem(),
    })
}

pub(crate) fn certificates(pem: &str) -> Result<Vec<CertificateDer<'static>>> {
    Ok(CertificateDer::pem_slice_iter(pem.as_bytes()).collect::<Result<Vec<_>, _>>()?)
}

pub(crate) fn roots(pem: &str) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for certificate in certificates(pem)? {
        roots.add(certificate)?;
    }
    Ok(roots)
}

pub(crate) fn key(pem: &str) -> Result<PrivateKeyDer<'static>> {
    Ok(PrivateKeyDer::from_pem_slice(pem.as_bytes())?)
}

pub(crate) fn worker_name(node: NodeId) -> String {
    format!("worker-{node}.cell.invalid")
}

pub(crate) fn proxy_name(node: NodeId) -> String {
    format!("proxy-{node}.cell.invalid")
}

pub(crate) fn controller_name(node: NodeId) -> String {
    format!("controller-{node}.cell.invalid")
}

pub(crate) fn node_server(
    info: &Info,
    certificate: &str,
    private_key: &str,
    protocols: Vec<Vec<u8>>,
) -> Result<rustls::ServerConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&info.ca_certificate)?),
        Arc::clone(&provider),
    )
    .build()?;
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_client_cert_verifier(verifier)
        .with_single_cert(certificates(certificate)?, key(private_key)?)?;
    config.alpn_protocols = protocols;
    Ok(config)
}

pub(crate) fn server(identity: &Identity, current: UnixMillis) -> Result<rustls::ServerConfig> {
    let key = KeyPair::generate()?;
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
    let certificate = params.signed_by(&key, &issuer(identity)?)?;
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots(&identity.info.ca_certificate)?),
        Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    )
    .allow_unauthenticated()
    .build()?;
    Ok(rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_client_cert_verifier(verifier)
    .with_single_cert(
        vec![certificate.der().clone()],
        self::key(&key.serialize_pem())?,
    )?)
}

#[derive(Clone, Copy)]
pub(crate) struct Credentials<'a> {
    pub(crate) certificate: &'a str,
    pub(crate) key: &'a str,
}

pub(crate) fn client(
    info: &Info,
    credentials: Option<Credentials<'_>>,
) -> Result<rustls::ClientConfig> {
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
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

const GRANT_PREFIX: &str = "spiffe://cell/";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Issued {
    pub(crate) certificate: String,
    pub(crate) key: String,
}

impl Issued {
    pub(crate) fn fingerprint(&self) -> Result<PeerDigest> {
        let certificates = certificates(&self.certificate)?;
        let leaf = certificates
            .first()
            .ok_or(Error::Invalid("certificate chain is empty"))?;
        Ok(PeerDigest::of(leaf.as_ref()))
    }

    pub(crate) fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }
}

// X.509 validity has whole-second precision; a caller that records a
// certificate's expiry next to it records this truncated time.
pub(crate) fn whole_seconds(at: UnixMillis) -> UnixMillis {
    UnixMillis::from_secs(at.as_secs())
}

fn certificate_time(at: UnixMillis) -> Result<time::OffsetDateTime> {
    let seconds = i64::try_from(at.as_secs()).unwrap_or(i64::MAX);
    Ok(time::OffsetDateTime::from_unix_timestamp(seconds)?)
}

fn unix_millis(at: time::OffsetDateTime) -> UnixMillis {
    UnixMillis::from_secs(u64::try_from(at.unix_timestamp()).unwrap_or(0))
}

pub(crate) fn grant_uri(cluster: ClusterId, scope: &str, fields: &[&dyn Display]) -> String {
    let mut uri = format!("{GRANT_PREFIX}{cluster}/{scope}");
    for field in fields {
        uri.push('/');
        uri.push_str(&field.to_string());
    }
    uri
}

pub(crate) fn issue_grant(
    identity: &Identity,
    uri: String,
    not_before: UnixMillis,
    not_after: UnixMillis,
) -> Result<Issued> {
    let key = KeyPair::generate()?;
    let mut params = CertificateParams::default();
    params.subject_alt_names = vec![SanType::URI(uri.try_into()?)];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.not_before = certificate_time(not_before)?;
    params.not_after = certificate_time(not_after)?;
    let certificate = params.signed_by(&key, &issuer(identity)?)?;
    Ok(Issued {
        certificate: certificate.pem(),
        key: key.serialize_pem(),
    })
}

// A short-lived client certificate whose single SAN URI names a cluster, a
// scope, and the fields that scope binds; the URI must round-trip exactly.
pub(crate) trait ScopedGrant: Sized {
    const SCOPE: &'static str;

    fn cluster(&self) -> ClusterId;

    fn fields(&self) -> Vec<&dyn Display>;

    fn from_fields(cluster: ClusterId, fields: &[&str]) -> Result<Self, Error>;

    fn uri(&self) -> String {
        grant_uri(self.cluster(), Self::SCOPE, &self.fields())
    }

    fn read(der: &[u8]) -> Result<(Self, UnixMillis)> {
        let certificate = CertificateGrant::read(der)?;
        let (cluster, fields) = certificate.fields(Self::SCOPE)?;
        let grant = Self::from_fields(cluster, &fields)?;
        if grant.uri() != certificate.uri {
            return Err(Error::Noncanonical(Self::SCOPE));
        }
        Ok((grant, certificate.expires_at))
    }
}

pub(crate) struct CertificateGrant {
    pub(crate) uri: String,
    pub(crate) expires_at: UnixMillis,
}

impl CertificateGrant {
    pub(crate) fn read(der: &[u8]) -> Result<Self> {
        let certificate = parse(der)?;
        let names = certificate
            .subject_alternative_name()
            .map_err(|_| Error::Invalid("grant certificate has invalid names"))?
            .ok_or(Error::Invalid("grant certificate has no grant"))?;
        let [GeneralName::URI(uri)] = names.value.general_names.as_slice() else {
            return Err(Error::Invalid(
                "grant certificate needs exactly one scoped URI",
            ));
        };
        Ok(Self {
            uri: (*uri).to_owned(),
            expires_at: UnixMillis::from_secs(
                u64::try_from(certificate.validity().not_after.timestamp()).unwrap_or(0),
            ),
        })
    }

    pub(crate) fn fields(&self, scope: &str) -> Result<(ClusterId, Vec<&str>)> {
        let mut fields = self
            .uri
            .strip_prefix(GRANT_PREFIX)
            .ok_or(Error::Invalid("grant URI is not a cell identity"))?
            .split('/');
        let cluster = fields.next().map(field).transpose()?;
        match (cluster, fields.next()) {
            (Some(cluster), Some(actual)) if actual == scope => Ok((cluster, fields.collect())),
            _ => Err(Error::Invalid("certificate does not carry this grant")),
        }
    }
}

pub(crate) fn field<T: FromStr>(value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| Error::Invalid("grant field is malformed"))
}

fn parse(der: &[u8]) -> Result<x509_parser::certificate::X509Certificate<'_>> {
    let (_, certificate) = x509_parser::parse_x509_certificate(der)
        .map_err(|_| Error::Invalid("certificate is not valid X.509"))?;
    Ok(certificate)
}

pub(crate) fn serves_worker_name(certificate: &str, node: NodeId) -> Result<bool> {
    let certificates = certificates(certificate)?;
    let leaf = certificates
        .first()
        .ok_or(Error::Invalid("certificate chain is empty"))?;
    let certificate = parse(leaf.as_ref())?;
    let server = certificate
        .extended_key_usage()
        .map_err(|_| Error::Invalid("certificate has invalid key usages"))?
        .is_some_and(|usage| usage.value.server_auth);
    let name = worker_name(node);
    let named = certificate
        .subject_alternative_name()
        .map_err(|_| Error::Invalid("certificate has invalid names"))?
        .is_some_and(|names| {
            names
                .value
                .general_names
                .iter()
                .any(|entry| matches!(entry, GeneralName::DNSName(dns) if *dns == name))
        });
    Ok(server && named)
}

// Opens TLS to a worker's node identity and requires the worker to select `alpn`.
pub(crate) async fn connect_worker<S>(
    info: &Info,
    credentials: Credentials<'_>,
    node: NodeId,
    alpn: &[u8],
    stream: S,
) -> crate::error::Result<TlsStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut config = client(info, Some(credentials))?;
    config.alpn_protocols = vec![alpn.to_vec()];
    let name = ServerName::try_from(worker_name(node)).map_err(Error::from)?;
    let stream = TlsConnector::from(Arc::new(config))
        .connect(name, stream)
        .await?;
    if stream.get_ref().1.alpn_protocol() != Some(alpn) {
        return Err(crate::error::Error::denied(
            "worker selected another protocol",
        ));
    }
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::testing;

    const NOW: UnixMillis = UnixMillis::from_secs(1_700_000_000);

    fn identity() -> testing::Result<Identity> {
        let endpoint = Endpoint::try_from("10.0.0.10:7000".parse::<std::net::SocketAddr>()?)?;
        Ok(bootstrap(NodeId::new(), endpoint, NOW)?)
    }

    #[test]
    fn test_a_signed_worker_certificate_serves_only_its_own_name() -> testing::Result {
        let identity = identity()?;
        let node = NodeId::new();
        let key = KeyPair::generate()?;
        let certificate = sign(&identity, node, Role::Worker, &csr(&key)?, NOW)?;
        assert_eq!(certificate.member.node, node);
        assert_eq!(certificate.member.cluster, identity.info.id);
        assert_eq!(certificate.member.expires_at, NOW + CERT_TTL);
        assert!(serves_worker_name(&certificate.certificate, node)?);
        assert!(!serves_worker_name(
            &certificate.certificate,
            NodeId::new()
        )?);
        let proxy = sign(&identity, node, Role::Proxy, &csr(&key)?, NOW)?;
        assert!(!serves_worker_name(&proxy.certificate, node)?);
        Ok(())
    }

    #[test]
    fn test_a_malformed_signing_request_is_rejected() -> testing::Result {
        let identity = identity()?;
        let error = sign(&identity, NodeId::new(), Role::Worker, b"not a csr", NOW);
        assert!(matches!(error, Err(Error::Request)));
        Ok(())
    }

    #[test]
    fn test_a_grant_round_trips_its_scope_and_fields() -> testing::Result {
        let identity = identity()?;
        let node = NodeId::new();
        let uri = grant_uri(identity.info.id, "enroll", &[&node, &"worker"]);
        let issued = issue_grant(&identity, uri, NOW, NOW + Duration::from_secs(60))?;
        let der = certificates(&issued.certificate)?;
        let grant = CertificateGrant::read(der[0].as_ref())?;
        assert_eq!(grant.expires_at, NOW + Duration::from_secs(60));
        let (cluster, fields) = grant.fields("enroll")?;
        assert_eq!(cluster, identity.info.id);
        assert_eq!(field::<NodeId>(fields[0])?, node);
        assert_eq!(fields[1], "worker");
        assert!(grant.fields("renew").is_err());
        assert!(field::<NodeId>("not-an-id").is_err());
        Ok(())
    }
}
