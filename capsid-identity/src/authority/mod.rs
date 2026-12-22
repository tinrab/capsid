use std::time::Duration;

use capsid_model::{
    ClusterId, NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
    versions,
};
use rcgen::{
    CertificateParams, CertificateSigningRequestParams, ExtendedKeyUsagePurpose, Issuer, KeyPair,
    SanType,
};
use serde::{Deserialize, Serialize};

use crate::{
    cluster::{CERT_TTL, Certificate, ControlTransport, Identity, Info, MemberInfo},
    digest::PeerDigest,
    error::{Error, Result},
    names::{member_uri, server_name},
    params::{self, whole_seconds},
    pem::leaf,
    tls::Credentials,
};

const AUTHORITY_TTL: Duration = Duration::from_hours(5 * 365 * 24);

pub fn bootstrap(
    node: NodeId,
    endpoint: Option<Endpoint>,
    current: UnixMillis,
) -> Result<Identity> {
    let key = KeyPair::generate()?;
    let params = params::authority("Capsid cluster CA", current, AUTHORITY_TTL)?;
    let certificate = params.self_signed(&key)?;
    Ok(Identity {
        info: Info {
            controllers: endpoint.into_iter().collect(),
            schema_version: versions::STATE_RECORD,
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
    let mut request = CertificateSigningRequestParams::from_der(&csr.into())
        .map_err(|error| Error::invalid("invalid certificate request").with_source(error))?;
    request.params = params::leaf(
        Some(&format!("capsid-{role}-{node}")),
        vec![
            SanType::URI(member_uri(identity.info.id, role, node).try_into()?),
            SanType::DnsName(server_name(role, node).try_into()?),
        ],
        vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ],
        current,
        CERT_TTL,
    )?;
    let certificate = request.signed_by(&issuer(identity)?)?;
    Ok(Certificate {
        member: MemberInfo {
            cluster: identity.info.id,
            node,
            role,
            expires_at: whole_seconds(current + CERT_TTL),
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
        Ok(PeerDigest::of(leaf(&self.certificate)?.as_ref()))
    }

    pub fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }
}

// A client certificate that names one grant.
pub fn issue_grant(
    identity: &Identity,
    uri: String,
    now: UnixMillis,
    ttl: Duration,
) -> Result<Issued> {
    let key = KeyPair::generate()?;
    let params = params::leaf(
        None,
        vec![SanType::URI(uri.try_into()?)],
        vec![ExtendedKeyUsagePurpose::ClientAuth],
        now,
        ttl,
    )?;
    let certificate = params.signed_by(&key, &issuer(identity)?)?;
    Ok(Issued {
        certificate: certificate.pem(),
        key: key.serialize_pem(),
    })
}

#[cfg(test)]
mod tests;
