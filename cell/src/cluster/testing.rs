use std::{collections::BTreeSet, net::SocketAddr};

use cell_model::{NodeId, Runtime};
use rcgen::KeyPair;
use cell_model::cluster::{Endpoint, Role};

use super::{Certificate, Enrollment, Grant, Identity, now, pki, registry::Registry};
use crate::{
    error::Result,
    node::{Capability, Capacity, Report},
};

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

pub(crate) fn reporting(capabilities: &[Capability]) -> Report {
    Report {
        peer_network: None,
        capabilities: capabilities.iter().copied().collect(),
        ingress: None,
        scheduling: None,
        execution_error: None,
        id: NodeId::new(),
        boot_id: "test".into(),
        architecture: "x86_64".into(),
        operating_system: "linux".into(),
        runtimes: BTreeSet::from([Runtime::Firecracker]),
        diagnostic_unjailed: true,
        minimum_isolation: Default::default(),
        capacity: Capacity {
            logical_cpus: 1,
            memory_total_mib: 1024,
            memory_available_mib: 1024,
            storage_total_bytes: 1 << 30,
            storage_available_bytes: 1 << 30,
            gpus: Default::default(),
        },
    }
}
