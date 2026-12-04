use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis};
use x509_parser::extensions::GeneralName;

use crate::{
    error::{Error, Result},
    names::{grant_uri, worker_name},
    pem::certificates,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubjectName {
    Uri(String),

    Dns(String),

    Other,
}

#[derive(Debug, Clone)]
pub struct Inspection {
    pub is_ca: bool,
    pub client_auth: bool,
    pub server_auth: bool,
    pub names: Vec<SubjectName>,
    pub expires_at: UnixMillis,
}

pub fn inspect(der: &[u8]) -> Result<Inspection> {
    let (_, certificate) = x509_parser::parse_x509_certificate(der)
        .map_err(|_| Error::Invalid("certificate is not valid X.509"))?;
    let usage = certificate
        .extended_key_usage()
        .map_err(|_| Error::Invalid("certificate has invalid key usages"))?;
    let names = certificate
        .subject_alternative_name()
        .map_err(|_| Error::Invalid("certificate has invalid names"))?
        .map(|names| {
            names
                .value
                .general_names
                .iter()
                .map(|name| match name {
                    GeneralName::URI(uri) => SubjectName::Uri((*uri).to_owned()),
                    GeneralName::DNSName(dns) => SubjectName::Dns((*dns).to_owned()),
                    _ => SubjectName::Other,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Inspection {
        is_ca: certificate.is_ca(),
        client_auth: usage.as_ref().is_some_and(|usage| usage.value.client_auth),
        server_auth: usage.as_ref().is_some_and(|usage| usage.value.server_auth),
        names,
        expires_at: UnixMillis::from_secs(
            u64::try_from(certificate.validity().not_after.timestamp()).unwrap_or(0),
        ),
    })
}

pub fn serves_worker_name(certificate: &str, node: NodeId) -> Result<bool> {
    let certificates = certificates(certificate)?;
    let leaf = certificates
        .first()
        .ok_or(Error::Invalid("certificate chain is empty"))?;
    let inspection = inspect(leaf.as_ref())?;
    let name = SubjectName::Dns(worker_name(node));
    Ok(inspection.server_auth && inspection.names.contains(&name))
}

pub fn member_node(cluster: ClusterId, role: Role, der: &[u8]) -> Result<NodeId> {
    let prefix = format!("{}/", grant_uri(cluster, role.as_str(), &[]));
    inspect(der)?
        .names
        .iter()
        .find_map(|name| match name {
            SubjectName::Uri(uri) => uri.strip_prefix(&prefix),
            _ => None,
        })
        .and_then(|node| node.parse().ok())
        .ok_or(Error::Invalid("certificate does not name a member"))
}
