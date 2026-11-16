use std::net::SocketAddr;

use rcgen::KeyPair;

use super::{
    Certificate, Endpoint, Enrollment, Grant, Identity, Role, now, pki, registry::Registry,
};
use crate::{domain::NodeId, error::Result};

const LOOPBACK: &str = "127.0.0.1:19000";

pub(crate) fn bootstrap(node: NodeId, endpoint: Endpoint) -> Result<Identity> {
    Ok(pki::bootstrap(node, endpoint, now()?)?)
}

pub(crate) fn authority() -> Result<Identity> {
    let address: SocketAddr = LOOPBACK
        .parse()
        .map_err(|error| crate::error::Error::internal("test endpoint").with_source(error))?;
    bootstrap(NodeId::new(), Endpoint::try_from(address)?)
}

pub(crate) fn enrollment(grant: &Grant, node: NodeId, role: Role) -> Result<Enrollment> {
    Ok(Enrollment {
        cluster: grant.cluster.id,
        node,
        role,
        token: grant.token.clone(),
        csr: pki::csr(&KeyPair::generate()?)?,
    })
}

pub(crate) fn enroll(registry: &mut Registry<'_>, role: Role, current: i64) -> Result<Certificate> {
    let grant = registry.token(role, 900, current)?;
    registry.enroll(&enrollment(&grant, NodeId::new(), role)?, current)
}
