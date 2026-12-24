use std::time::Duration;

use capsid_core::encoding;
use capsid_model::{ClusterId, NodeId, cluster::Role, time::UnixMillis};
use rustls::pki_types::{CertificateDer, UnixTime};
use x509_parser::{certificate::X509Certificate, extensions::GeneralName};

use crate::{
    cluster::{Certificate, Info, MemberInfo},
    digest::PeerDigest,
    error::{Error, Result},
    names::{member_name, worker_name},
    params::{CLOCK_MARGIN, unix_millis},
    pem::leaf,
    tls::member_verifier,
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

    pub begins_at: UnixMillis,

    pub expires_at: UnixMillis,
}

fn parse(der: &[u8]) -> Result<X509Certificate<'_>> {
    let (_, certificate) = x509_parser::parse_x509_certificate(der)
        .map_err(|error| Error::denied("certificate is not valid X.509").with_source(error))?;
    Ok(certificate)
}

pub(crate) fn public_key(der: &[u8]) -> Result<Vec<u8>> {
    Ok(parse(der)?.public_key().subject_public_key.data.to_vec())
}

pub fn inspect(der: &[u8]) -> Result<Inspection> {
    let certificate = parse(der)?;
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
        begins_at: unix_millis(certificate.validity().not_before.to_datetime())?,
        expires_at: unix_millis(certificate.validity().not_after.to_datetime())?,
    })
}

pub fn serves_worker_name(certificate: &str, node: NodeId) -> Result<bool> {
    let inspection = inspect(leaf(certificate)?.as_ref())?;
    let name = SubjectName::Dns(worker_name(node));
    Ok(inspection.server_auth && inspection.names.contains(&name))
}

pub fn member_node(cluster: ClusterId, role: Role, der: &[u8]) -> Result<NodeId> {
    let (named, node) = member(cluster, der)?;
    if named != role {
        return Err(Error::denied(format!(
            "the certificate is a {named}'s, not a {role}'s"
        )));
    }
    Ok(node)
}

// The member of `cluster` that a certificate names.
pub fn member(cluster: ClusterId, der: &[u8]) -> Result<(Role, NodeId)> {
    inspect(der)?
        .names
        .iter()
        .find_map(|name| match name {
            SubjectName::Uri(uri) => member_name(cluster, uri),
            _ => None,
        })
        .ok_or_else(|| Error::denied("certificate does not name a member"))
}

// A member's certificate, as its cluster's CA signed it.
pub struct Certified {
    pub certificate: Certificate,

    // When it was signed, in whole seconds.
    pub issued_at: UnixMillis,
}

// Reads a member's certificate that the CA of `cluster` signed. Whether it still
// holds is for the caller to decide.
pub fn certified(cluster: &Info, der: &[u8]) -> Result<Certified> {
    let inspection = inspect(der)?;
    let signed = UnixTime::since_unix_epoch(Duration::from_secs(inspection.begins_at.as_secs()));
    member_verifier(cluster)?
        .build()?
        .verify_client_cert(&CertificateDer::from(der), &[], signed)
        .map_err(|error| {
            Error::denied("certificate is not from this cluster").with_source(error)
        })?;
    let (role, node) = inspection
        .names
        .iter()
        .find_map(|name| match name {
            SubjectName::Uri(uri) => member_name(cluster.id, uri),
            _ => None,
        })
        .ok_or_else(|| Error::denied("certificate does not name a member"))?;
    Ok(Certified {
        certificate: Certificate {
            member: MemberInfo {
                cluster: cluster.id,
                node,
                role,
                expires_at: inspection.expires_at,
                certificate_sha256: PeerDigest::of(der),
            },
            certificate: encoding::pem("CERTIFICATE", der),
        },
        issued_at: inspection.begins_at + CLOCK_MARGIN,
    })
}
