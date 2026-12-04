use capsid_model::{
    ClusterId, NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use rcgen::{
    BasicConstraints, CertificateParams, CertificateSigningRequestParams, DistinguishedName,
    DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, KeyUsagePurpose, SanType,
};
use serde::{Deserialize, Serialize};

use crate::{
    cluster::{CERT_TTL, Certificate, ControlTransport, Identity, Info, MemberInfo},
    digest::PeerDigest,
    error::{Error, Result},
    names::{member_uri, server_name},
    pem::certificates,
    tls::Credentials,
};

// Certificates start a little in the past, so a peer whose clock runs behind
// still accepts a certificate issued now.
pub(crate) const CLOCK_SKEW: time::Duration = time::Duration::minutes(5);

const AUTHORITY_TTL: time::Duration = time::Duration::days(365 * 5);

pub fn bootstrap(node: NodeId, endpoint: Endpoint, current: UnixMillis) -> Result<Identity> {
    let key = KeyPair::generate()?;
    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let current = certificate_time(current)?;
    params.not_before = current - CLOCK_SKEW;
    params.not_after = current + AUTHORITY_TTL;
    let certificate = params.self_signed(&key)?;
    Ok(Identity {
        info: Info {
            controllers: vec![endpoint],
            version: versions::STATE_RECORD,
            id: ClusterId::new(),
            ca_certificate: certificate.pem(),
            libp2p: None,
            control_transport: ControlTransport::Tcp,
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

pub struct SigningRequest {
    pub csr: Vec<u8>,
    pub key: String,
}

impl SigningRequest {
    pub fn generate() -> Result<Self> {
        let key = KeyPair::generate()?;
        let csr = CertificateParams::default()
            .serialize_request(&key)?
            .der()
            .to_vec();
        Ok(Self {
            csr,
            key: key.serialize_pem(),
        })
    }
}

pub fn sign(
    identity: &Identity,
    node: NodeId,
    role: Role,
    csr: &[u8],
    current: UnixMillis,
) -> Result<Certificate> {
    let mut request =
        CertificateSigningRequestParams::from_der(&csr.into()).map_err(|_| Error::Request)?;
    let mut params = CertificateParams::default();
    params.subject_alt_names = vec![SanType::URI(
        member_uri(identity.info.id, role, node).try_into()?,
    )];
    params.distinguished_name = DistinguishedName::new();
    params
        .distinguished_name
        .push(DnType::CommonName, format!("capsid-{role}-{node}"));
    params.use_authority_key_identifier_extension = true;
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    params
        .extended_key_usages
        .push(ExtendedKeyUsagePurpose::ServerAuth);
    params
        .subject_alt_names
        .push(SanType::DnsName(server_name(role, node).try_into()?));
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    let current = certificate_time(current)?;
    params.not_before = current - CLOCK_SKEW;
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

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issued {
    pub certificate: String,
    pub key: String,
}

impl Issued {
    pub fn fingerprint(&self) -> Result<PeerDigest> {
        let certificates = certificates(&self.certificate)?;
        let leaf = certificates
            .first()
            .ok_or(Error::Invalid("certificate chain is empty"))?;
        Ok(PeerDigest::of(leaf.as_ref()))
    }

    pub fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }
}

pub fn issue_grant(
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

// X.509 validity has whole-second precision; a caller that records a
// certificate's expiry next to it records this truncated time.
pub fn whole_seconds(at: UnixMillis) -> UnixMillis {
    UnixMillis::from_secs(at.as_secs())
}

pub(crate) fn certificate_time(at: UnixMillis) -> Result<time::OffsetDateTime> {
    let seconds = i64::try_from(at.as_secs()).unwrap_or(i64::MAX);
    Ok(time::OffsetDateTime::from_unix_timestamp(seconds)?)
}

fn unix_millis(at: time::OffsetDateTime) -> UnixMillis {
    UnixMillis::from_secs(u64::try_from(at.unix_timestamp()).unwrap_or(0))
}

#[cfg(test)]
mod tests;
