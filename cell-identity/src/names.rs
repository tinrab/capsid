use std::fmt::Display;

use cell_model::{ClusterId, NodeId, cluster::Role};

pub(crate) const SPIFFE_PREFIX: &str = "spiffe://cell/";

pub fn worker_name(node: NodeId) -> String {
    format!("worker-{node}.cell.invalid")
}

pub fn proxy_name(node: NodeId) -> String {
    format!("proxy-{node}.cell.invalid")
}

pub fn controller_name(node: NodeId) -> String {
    format!("controller-{node}.cell.invalid")
}

pub fn server_name(role: Role, node: NodeId) -> String {
    match role {
        Role::Worker => worker_name(node),
        Role::Proxy => proxy_name(node),
        Role::Controller => controller_name(node),
    }
}

pub fn grant_uri(cluster: ClusterId, scope: &str, fields: &[&dyn Display]) -> String {
    let mut uri = format!("{SPIFFE_PREFIX}{cluster}/{scope}");
    for field in fields {
        uri.push('/');
        uri.push_str(&field.to_string());
    }
    uri
}

pub fn member_uri(cluster: ClusterId, role: Role, node: NodeId) -> String {
    grant_uri(cluster, role.as_str(), &[&node])
}
