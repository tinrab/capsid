use std::time::Duration;

use capsid_core::IgnoreNotFound;
use capsid_host::StateRoot;
use capsid_model::{NodeId, cluster::Endpoint, time::UnixMillis};
use serde::{Deserialize, Serialize};

use crate::{
    authority::{CertificateAuthority, SigningRequest},
    cluster::Certificate,
    credentials::private_read,
    error::Result,
    tls::Credentials,
};

// How long before its end each certificate is replaced.
const MEMBER_RENEWAL_MARGIN: Duration = Duration::from_hours(1);

const SERVER_RENEWAL_MARGIN: Duration = Duration::from_hours(60 * 24);

// What the CA signed for one key of a controller.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerCertificates {
    // What it shows other hosts, and signs vouchers with.
    pub member: Certificate,

    // What it serves the cluster and the network API with.
    pub server: Certificate,

    // The address that `server` names.
    pub endpoint: Option<Endpoint>,
}

// A controller's own certificates and their key. They are on its disk, so that a
// controller whose keyring is sealed still reaches the others and is reached.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerCredentials {
    pub certificates: ControllerCertificates,

    pub key: String,
}

impl ControllerCredentials {
    pub fn issue(
        authority: &CertificateAuthority,
        node: NodeId,
        endpoint: Option<Endpoint>,
        now: UnixMillis,
    ) -> Result<Self> {
        let request = SigningRequest::generate()?;
        Ok(Self {
            certificates: authority.certify_controller(node, endpoint, &request.csr, now)?,
            key: request.key,
        })
    }

    pub fn load(root: &StateRoot) -> Result<Self> {
        private_read(&root.cluster().credentials())
    }

    pub fn load_if_present(root: &StateRoot) -> Result<Option<Self>> {
        private_read(&root.cluster().credentials()).ignore_not_found()
    }

    pub fn save(&self, root: &StateRoot) -> Result<()> {
        Ok(capsid_host::atomic_json(
            &root.cluster().credentials(),
            self,
        )?)
    }

    // Whether they need replacing, for a controller that others reach at
    // `endpoint`.
    pub fn due(&self, endpoint: Option<Endpoint>, now: UnixMillis) -> bool {
        let ControllerCertificates {
            member,
            server,
            endpoint: named,
        } = &self.certificates;
        *named != endpoint
            || member.member.expires_at <= now + MEMBER_RENEWAL_MARGIN
            || server.member.expires_at <= now + SERVER_RENEWAL_MARGIN
    }

    // What it shows other hosts.
    pub fn member(&self) -> Credentials<'_> {
        Credentials {
            certificate: &self.certificates.member.certificate,
            key: &self.key,
        }
    }
}
