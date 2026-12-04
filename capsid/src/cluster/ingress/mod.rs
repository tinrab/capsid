mod credentials;
mod remote;
mod server;

pub(crate) use credentials::{Configuration, export, prepare, retain};
pub(crate) use remote::{Remote, Remotes};
pub(crate) use server::{listen, serve, server_capable};

pub(crate) const ALPN: &[u8] = b"capsid-service-ingress-v1";

#[cfg(test)]
mod tests;
