use std::time::Duration;

use capsid_model::time::UnixMillis;
use rcgen::{CertificateParams, KeyPair, PKCS_ECDSA_P256_SHA256};
use rustls::ServerConfig;
use zeroize::Zeroizing;

use crate::{
    error::Result,
    params,
    pem::certificates,
    project_ca::{self, LeafSpec, Root},
    tls,
};

const ROOT_TTL: Duration = Duration::from_hours(3_650 * 24);

const LEAF_TTL: Duration = Duration::from_hours(24);

// The authority under which the egress gateways of a cluster stand for the
// hosts that have a secret. Sandboxes trust it, and nothing else does.
pub fn generate_root(now: UnixMillis) -> Result<Root> {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
    let certificate =
        params::authority("Capsid egress gateway", now, ROOT_TTL)?.self_signed(&key)?;
    Ok(Root {
        certificate: certificate.pem(),
        key: Zeroizing::new(key.serialize_der()),
        expires_at: params::whole_seconds(now + ROOT_TTL),
    })
}

// A leaf for `host` with the key of a request, and the authority below it.
pub fn sign(root: &str, key: &[u8], host: &str, request: &str, now: UnixMillis) -> Result<String> {
    let leaf = project_ca::sign_request(
        root,
        key,
        request,
        &LeafSpec {
            names: &[host.to_owned()],
            ttl: LEAF_TTL,
            now,
        },
    )?;
    Ok(format!("{}{root}", leaf.certificate))
}

// The key of a gateway's leaves, and the request that has it signed. The leader
// writes the host into each leaf.
pub struct LeafRequest {
    key: KeyPair,

    pem: String,
}

impl LeafRequest {
    pub fn generate() -> Result<Self> {
        let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)?;
        let pem = CertificateParams::default()
            .serialize_request(&key)?
            .pem()?;
        Ok(Self { key, pem })
    }

    pub fn pem(&self) -> &str {
        &self.pem
    }

    pub fn server_config(&self, chain: &str) -> Result<ServerConfig> {
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(self.key.serialize_der());
        Ok(tls::server_builder()?
            .with_no_client_auth()
            .with_single_cert(certificates(chain)?, key.into())?)
    }
}
