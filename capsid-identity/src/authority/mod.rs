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
use zeroize::Zeroizing;

use crate::{
    cluster::{CERT_TTL, Certificate, ControlTransport, Identity, Info, MemberInfo},
    controller::ControllerCertificates,
    digest::PeerDigest,
    error::{Error, Result},
    inspection::public_key,
    names::{LOCAL_CONTROLLER, controller_name, member_uri, server_name},
    params::{self, whole_seconds},
    pem::leaf,
    tls::Credentials,
};

const AUTHORITY_TTL: Duration = Duration::from_hours(5 * 365 * 24);

// How long the certificate of a controller's servers lasts. A controller whose
// keyring is sealed can't renew it, and people reach it there to unseal it.
const SERVER_TTL: Duration = Duration::from_hours(90 * 24);

// A new cluster, whose first controller is `node`.
pub fn bootstrap(
    node: NodeId,
    endpoint: Option<Endpoint>,
    now: UnixMillis,
) -> Result<(Identity, CertificateAuthority)> {
    let key = KeyPair::generate()?;
    let params = params::authority("Capsid cluster CA", now, AUTHORITY_TTL)?;
    let identity = Identity {
        info: Info {
            controllers: endpoint.into_iter().collect(),
            schema_version: versions::STATE_RECORD,
            id: ClusterId::new(),
            ca_certificate: params.self_signed(&key)?.pem(),
            libp2p: None,
            control_transport: ControlTransport::Tcp,
        },
        node,
        endpoint,
    };
    let authority = CertificateAuthority::open(&identity.info, &key.serialize_der())?;
    Ok((identity, authority))
}

// The cluster's CA with its key, which signs every certificate of the cluster's
// hosts.
pub struct CertificateAuthority {
    cluster: ClusterId,

    issuer: Issuer<'static, KeyPair>,
}

impl CertificateAuthority {
    // `key` is in PKCS#8 DER.
    pub fn open(cluster: &Info, key: &[u8]) -> Result<Self> {
        let issuer = params::issuer(&cluster.ca_certificate, key)?;
        if issuer.key().public_key_raw() != public_key(&leaf(&cluster.ca_certificate)?)? {
            return Err(Error::corrupt(
                "the stored key is not that of the cluster's CA certificate",
            ));
        }
        Ok(Self {
            cluster: cluster.id,
            issuer,
        })
    }

    pub fn key(&self) -> Zeroizing<Vec<u8>> {
        Zeroizing::new(self.issuer.key().serialize_der())
    }

    pub fn sign(
        &self,
        node: NodeId,
        role: Role,
        csr: &[u8],
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Certificate> {
        let names = vec![
            SanType::URI(member_uri(self.cluster, role, node).try_into()?),
            SanType::DnsName(server_name(role, node).try_into()?),
        ];
        let usages = vec![
            ExtendedKeyUsagePurpose::ClientAuth,
            ExtendedKeyUsagePurpose::ServerAuth,
        ];
        self.issue(node, role, csr, names, usages, now, ttl)
    }

    // What the controller on `node` shows other hosts, and what it serves
    // them with at `endpoint`, for one key.
    pub fn certify_controller(
        &self,
        node: NodeId,
        endpoint: Option<Endpoint>,
        csr: &[u8],
        now: UnixMillis,
    ) -> Result<ControllerCertificates> {
        // Clients of the network API check the node's name, whatever address
        // serves it.
        let mut names = vec![
            SanType::DnsName(LOCAL_CONTROLLER.try_into()?),
            SanType::DnsName(controller_name(node).try_into()?),
        ];
        if let Some(endpoint) = endpoint {
            names.push(SanType::IpAddress(endpoint.address().ip()));
        }

        let role = Role::Controller;
        let usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        Ok(ControllerCertificates {
            member: self.sign(node, role, csr, now, CERT_TTL)?,
            server: self.issue(node, role, csr, names, usages, now, SERVER_TTL)?,
            endpoint,
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "each is a part of the certificate"
    )]
    fn issue(
        &self,
        node: NodeId,
        role: Role,
        csr: &[u8],
        names: Vec<SanType>,
        usages: Vec<ExtendedKeyUsagePurpose>,
        now: UnixMillis,
        ttl: Duration,
    ) -> Result<Certificate> {
        let mut request = CertificateSigningRequestParams::from_der(&csr.into())
            .map_err(|error| Error::invalid("invalid certificate request").with_source(error))?;
        let subject = format!("capsid-{role}-{node}");
        request.params = params::leaf(Some(&subject), names, usages, now, ttl)?;
        let certificate = request.signed_by(&self.issuer)?;
        Ok(Certificate {
            member: MemberInfo {
                cluster: self.cluster,
                node,
                role,
                expires_at: whole_seconds(now + ttl),
                certificate_sha256: PeerDigest::of(certificate.der()),
            },
            certificate: certificate.pem(),
        })
    }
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

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issued {
    pub certificate: String,

    pub key: String,
}

impl Issued {
    pub fn credentials(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificate,
            key: &self.key,
        }
    }
}

// A client certificate that names one grant.
pub fn issue_grant(
    authority: &CertificateAuthority,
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
    let certificate = params.signed_by(&key, &authority.issuer)?;
    Ok(Issued {
        certificate: certificate.pem(),
        key: key.serialize_pem(),
    })
}

#[cfg(test)]
mod tests;
