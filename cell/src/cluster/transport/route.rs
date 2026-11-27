use hyper::http::Method;
use cell_model::cluster::Role;

use crate::{
    cluster::{BODY_LIMIT, controllers, dispatch::EXECUTION_BODY_LIMIT, egress_authority},
    egress::grants::MAX_CREDENTIAL_BYTES,
    error::{Error, Result},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Traffic {
    Control,

    // Guest-driven authority work shares the bounded bulk pool so it cannot consume
    // the peer runtime's reserved heartbeat and lifecycle-control stream capacity.
    Bulk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Audience {
    Controllers,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Raft,
    JoinController,
    ControllerArtifact,
    Enroll,
    WorkerIdentity,
    ProxyIdentity,
    WorkerRenew,
    ProxyRenew,
    WorkerPeerAuthority,
    ProxyPeerAuthority,
    WorkerPeerBinding,
    ProxyPeerBinding,
    Connect,
    Heartbeat,
    Disconnect,
    Execution,
    Artifact,
    SecretEnvironment,
    Egress,
    EgressCredential,
    Private,
    Guest,
    DirectAttachment,
    Attachments,
    Attachment,
    WorkspaceData,
    ProxyRoutes,
    ProxyClose,
    ProxyRelay,
    ProxyOutbound,
}

impl Route {
    pub(crate) fn identity(role: Role) -> Result<Self> {
        member(role, Self::WorkerIdentity, Self::ProxyIdentity)
    }

    pub(crate) fn renew(role: Role) -> Result<Self> {
        member(role, Self::WorkerRenew, Self::ProxyRenew)
    }

    pub(crate) fn peer_binding(role: Role) -> Result<Self> {
        member(role, Self::WorkerPeerBinding, Self::ProxyPeerBinding)
    }

    pub(crate) fn peer_authority(role: Role) -> Result<Self> {
        member(role, Self::WorkerPeerAuthority, Self::ProxyPeerAuthority)
    }

    const ALL: [Self; 30] = [
        Self::Raft,
        Self::JoinController,
        Self::ControllerArtifact,
        Self::Enroll,
        Self::WorkerIdentity,
        Self::ProxyIdentity,
        Self::WorkerRenew,
        Self::ProxyRenew,
        Self::WorkerPeerAuthority,
        Self::ProxyPeerAuthority,
        Self::WorkerPeerBinding,
        Self::ProxyPeerBinding,
        Self::Connect,
        Self::Heartbeat,
        Self::Disconnect,
        Self::Execution,
        Self::Artifact,
        Self::SecretEnvironment,
        Self::Egress,
        Self::EgressCredential,
        Self::Private,
        Self::Guest,
        Self::DirectAttachment,
        Self::Attachments,
        Self::Attachment,
        Self::WorkspaceData,
        Self::ProxyRoutes,
        Self::ProxyClose,
        Self::ProxyRelay,
        Self::ProxyOutbound,
    ];

    pub(crate) fn parse(path: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|route| route.path() == path)
    }

    pub(crate) fn path(self) -> &'static str {
        match self {
            Self::Raft => "/controller/v1/raft",
            Self::JoinController => "/cluster/v1/join-controller",
            Self::ControllerArtifact => "/controller/v1/artifact",
            Self::Enroll => "/cluster/v1/enroll",
            Self::WorkerIdentity => "/worker/v1/identity",
            Self::ProxyIdentity => "/proxy/v1/identity",
            Self::WorkerRenew => "/worker/v1/renew",
            Self::ProxyRenew => "/proxy/v1/renew",
            Self::WorkerPeerAuthority => "/worker/v1/peer-authority",
            Self::ProxyPeerAuthority => "/proxy/v1/peer-authority",
            Self::WorkerPeerBinding => "/worker/v1/peer-binding",
            Self::ProxyPeerBinding => "/proxy/v1/peer-binding",
            Self::Connect => "/worker/v1/connect",
            Self::Heartbeat => "/worker/v1/heartbeat",
            Self::Disconnect => "/worker/v1/disconnect",
            Self::Execution => "/worker/v1/execution",
            Self::Artifact => "/worker/v1/artifact",
            Self::SecretEnvironment => "/worker/v1/secret-environment",
            Self::Egress => "/worker/v1/egress",
            Self::EgressCredential => "/worker/v1/egress-credential",
            Self::Private => "/worker/v1/private",
            Self::Guest => "/worker/v1/guest",
            Self::DirectAttachment => "/worker/v1/direct-attachment",
            Self::Attachments => "/worker/v1/attachments",
            Self::Attachment => "/worker/v1/attachment",
            Self::WorkspaceData => "/worker/v1/workspace-data",
            Self::ProxyRoutes => "/proxy/v1/routes",
            Self::ProxyClose => "/proxy/v1/close",
            Self::ProxyRelay => "/proxy/v1/relay",
            Self::ProxyOutbound => "/proxy/v1/outbound",
        }
    }

    pub(crate) fn method(self) -> Method {
        match self {
            Self::WorkerIdentity | Self::ProxyIdentity => Method::GET,
            _ => Method::POST,
        }
    }

    pub(crate) fn audience(self) -> Audience {
        match self {
            Self::Raft | Self::JoinController | Self::ControllerArtifact => Audience::Controllers,
            _ => Audience::Leader,
        }
    }

    pub(crate) fn traffic(self) -> Traffic {
        match self {
            Self::Artifact
            | Self::Attachment
            | Self::WorkspaceData
            | Self::Egress
            | Self::EgressCredential
            | Self::Guest
            | Self::ControllerArtifact => Traffic::Bulk,
            _ => Traffic::Control,
        }
    }

    // Requests a management peer may send before its transport binding is armed.
    pub(crate) fn binds_peer(self) -> bool {
        matches!(
            self,
            Self::Enroll | Self::WorkerPeerBinding | Self::ProxyPeerBinding
        )
    }

    pub(crate) fn request_limit(self) -> usize {
        match self {
            Self::Egress | Self::EgressCredential => egress_authority::BODY_LIMIT,
            Self::Raft | Self::JoinController | Self::ControllerArtifact => controllers::BODY_LIMIT,
            Self::Execution
            | Self::SecretEnvironment
            | Self::ProxyRoutes
            | Self::ProxyClose
            | Self::ProxyRelay
            | Self::ProxyOutbound => EXECUTION_BODY_LIMIT,
            _ => BODY_LIMIT,
        }
    }

    pub(crate) fn response_limit(self) -> usize {
        match self {
            Self::EgressCredential => MAX_CREDENTIAL_BYTES,
            Self::Egress => egress_authority::RESPONSE_LIMIT,
            Self::Artifact | Self::Attachments => EXECUTION_BODY_LIMIT,
            route => route.request_limit(),
        }
    }
}

fn member(role: Role, worker: Route, proxy: Route) -> Result<Route> {
    match role {
        Role::Worker => Ok(worker),
        Role::Proxy => Ok(proxy),
        Role::Controller => Err(Error::invalid(
            "controllers do not use worker credential flows",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_route_parses_from_its_path() {
        for route in Route::ALL {
            assert_eq!(Route::parse(route.path()), Some(route));
        }
        assert_eq!(Route::parse("/worker/v1/unknown"), None);
    }
}
