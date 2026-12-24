use std::fmt::Display;

use capsid_model::{ClusterId, NodeId, cluster::Role};

pub(crate) const SPIFFE_PREFIX: &str = "spiffe://capsid/";

// What a controller is called on the socket in its own state directory.
pub const LOCAL_CONTROLLER: &str = "controller.capsid.invalid";

pub fn worker_name(node: NodeId) -> String {
    format!("worker-{node}.capsid.invalid")
}

pub fn proxy_name(node: NodeId) -> String {
    format!("proxy-{node}.capsid.invalid")
}

pub fn controller_name(node: NodeId) -> String {
    format!("controller-{node}.capsid.invalid")
}

pub fn server_name(role: Role, node: NodeId) -> String {
    match role {
        Role::Worker => worker_name(node),
        Role::Proxy => proxy_name(node),
        Role::Controller => controller_name(node),
    }
}

pub(crate) fn grant_uri(cluster: ClusterId, scope: &str, fields: &[&dyn Display]) -> String {
    let mut uri = format!("{SPIFFE_PREFIX}{cluster}/{scope}");
    for field in fields {
        uri.push('/');
        uri.push_str(&field.to_string());
    }
    uri
}

pub(crate) fn member_uri(cluster: ClusterId, role: Role, node: NodeId) -> String {
    grant_uri(cluster, role.as_str(), &[&node])
}

// The member that `uri` names, if it is one of `cluster`.
pub(crate) fn member_name(cluster: ClusterId, uri: &str) -> Option<(Role, NodeId)> {
    let member = uri
        .strip_prefix(SPIFFE_PREFIX)?
        .strip_prefix(&cluster.to_string())?;
    let (role, node) = member.strip_prefix('/')?.split_once('/')?;
    Some((role.parse().ok()?, node.parse().ok()?))
}
