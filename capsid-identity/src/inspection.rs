use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis};
use x509_parser::extensions::GeneralName;

use crate::{
    error::{Error, Result},
    names::{grant_uri, worker_name},
    params::unix_millis,
    pem::leaf,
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
        .map_err(|error| Error::denied("certificate is not valid X.509").with_source(error))?;
    let usage = certificate
        .extended_key_usage()
        .map_err(|error| Error::denied("certificate has invalid key usages").with_source(error))?;
    let names = certificate
        .subject_alternative_name()
        .map_err(|error| Error::denied("certificate has invalid names").with_source(error))?
        .map_or_default(|names| {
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
        });
    Ok(Inspection {
        is_ca: certificate.is_ca(),
        client_auth: usage.as_ref().is_some_and(|usage| usage.value.client_auth),
        server_auth: usage.as_ref().is_some_and(|usage| usage.value.server_auth),
        names,
        expires_at: unix_millis(certificate.validity().not_after.to_datetime())?,
    })
}

pub fn serves_worker_name(certificate: &str, node: NodeId) -> Result<bool> {
    let inspection = inspect(leaf(certificate)?.as_ref())?;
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
        .ok_or_else(|| Error::denied("certificate does not name a member"))
}
