mod credentials;
mod remote;
mod server;

pub(crate) use credentials::{Configuration, export, prepare, retain};
pub(crate) use remote::Remote;
pub(crate) use server::{listen, serve, server_capable};

use crate::{node::Inspection, versions};

pub(crate) const ALPN: &[u8] = b"cell-service-ingress-v1";

pub(crate) fn capable(report: &Inspection) -> bool {
    report.ingress.is_some_and(|ingress| {
        ingress.available()
            && ingress.version() == versions::CLUSTER_PROTOCOL
            && ingress.validate().is_ok()
    })
}

#[cfg(test)]
mod tests;
