use capsid_egress::grants::MAX_CREDENTIAL_BYTES;
use capsid_model::cluster::Role;
use hyper::http::Method;

use crate::cluster::{
    BODY_LIMIT, controllers,
    dispatch::{EXECUTION_BODY_LIMIT, UPLOAD_BODY_LIMIT},
    egress_authority,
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

// Node-credential routes carry the node role (worker or proxy); callers build
// them with `membership::node_role`, so a controller role never reaches them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Raft,
    JoinController,
    ControllerArtifact,
    Enroll,
    Identity(Role),
    Renew(Role),
    PeerAuthority(Role),
    PeerBinding(Role),
    Connect,
    Heartbeat,
    Disconnect,
    Execution,
    Artifact,
    Upload,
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

struct Attributes {
    path: &'static str,
    method: Method,
    audience: Audience,
    traffic: Traffic,
    request_limit: usize,
    response_limit: usize,
}

const fn post(
    path: &'static str,
    audience: Audience,
    traffic: Traffic,
    limit: usize,
) -> Attributes {
    Attributes {
        path,
        method: Method::POST,
        audience,
        traffic,
        request_limit: limit,
        response_limit: limit,
    }
}

const fn leader(path: &'static str) -> Attributes {
    post(path, Audience::Leader, Traffic::Control, BODY_LIMIT)
}

const fn execution(path: &'static str) -> Attributes {
    post(
        path,
        Audience::Leader,
        Traffic::Control,
        EXECUTION_BODY_LIMIT,
    )
}

const fn controller(path: &'static str, traffic: Traffic) -> Attributes {
    post(
        path,
        Audience::Controllers,
        traffic,
        controllers::BODY_LIMIT,
    )
}

const fn by_role(role: Role, worker: &'static str, proxy: &'static str) -> &'static str {
    match role {
        Role::Proxy => proxy,
        Role::Worker | Role::Controller => worker,
    }
}

impl Route {
    pub(crate) fn parse(path: &str) -> Option<Self> {
        let route = match path {
            "/controller/v1/raft" => Self::Raft,
            "/cluster/v1/join-controller" => Self::JoinController,
            "/controller/v1/artifact" => Self::ControllerArtifact,
            "/cluster/v1/enroll" => Self::Enroll,
            "/worker/v1/identity" => Self::Identity(Role::Worker),
            "/proxy/v1/identity" => Self::Identity(Role::Proxy),
            "/worker/v1/renew" => Self::Renew(Role::Worker),
            "/proxy/v1/renew" => Self::Renew(Role::Proxy),
            "/worker/v1/peer-authority" => Self::PeerAuthority(Role::Worker),
            "/proxy/v1/peer-authority" => Self::PeerAuthority(Role::Proxy),
            "/worker/v1/peer-binding" => Self::PeerBinding(Role::Worker),
            "/proxy/v1/peer-binding" => Self::PeerBinding(Role::Proxy),
            "/worker/v1/connect" => Self::Connect,
            "/worker/v1/heartbeat" => Self::Heartbeat,
            "/worker/v1/disconnect" => Self::Disconnect,
            "/worker/v1/execution" => Self::Execution,
            "/worker/v1/artifact" => Self::Artifact,
            "/worker/v1/upload" => Self::Upload,
            "/worker/v1/secret-environment" => Self::SecretEnvironment,
            "/worker/v1/egress" => Self::Egress,
            "/worker/v1/egress-credential" => Self::EgressCredential,
            "/worker/v1/private" => Self::Private,
            "/worker/v1/guest" => Self::Guest,
            "/worker/v1/direct-attachment" => Self::DirectAttachment,
            "/worker/v1/attachments" => Self::Attachments,
            "/worker/v1/attachment" => Self::Attachment,
            "/worker/v1/workspace-data" => Self::WorkspaceData,
            "/proxy/v1/routes" => Self::ProxyRoutes,
            "/proxy/v1/close" => Self::ProxyClose,
            "/proxy/v1/relay" => Self::ProxyRelay,
            "/proxy/v1/outbound" => Self::ProxyOutbound,
            _ => return None,
        };
        Some(route)
    }

    fn attributes(self) -> Attributes {
        use Audience::Leader;
        use Traffic::{Bulk, Control};

        match self {
            Self::Raft => controller("/controller/v1/raft", Control),
            Self::JoinController => controller("/cluster/v1/join-controller", Control),
            Self::ControllerArtifact => controller("/controller/v1/artifact", Bulk),
            Self::Enroll => leader("/cluster/v1/enroll"),
            Self::Identity(role) => Attributes {
                method: Method::GET,
                ..leader(by_role(role, "/worker/v1/identity", "/proxy/v1/identity"))
            },
            Self::Renew(role) => leader(by_role(role, "/worker/v1/renew", "/proxy/v1/renew")),
            Self::PeerAuthority(role) => leader(by_role(
                role,
                "/worker/v1/peer-authority",
                "/proxy/v1/peer-authority",
            )),
            Self::PeerBinding(role) => leader(by_role(
                role,
                "/worker/v1/peer-binding",
                "/proxy/v1/peer-binding",
            )),
            Self::Connect => leader("/worker/v1/connect"),
            Self::Heartbeat => leader("/worker/v1/heartbeat"),
            Self::Disconnect => leader("/worker/v1/disconnect"),
            Self::Execution => execution("/worker/v1/execution"),
            Self::Artifact => Attributes {
                response_limit: EXECUTION_BODY_LIMIT,
                ..post("/worker/v1/artifact", Leader, Bulk, BODY_LIMIT)
            },
            Self::Upload => Attributes {
                request_limit: UPLOAD_BODY_LIMIT,
                ..post("/worker/v1/upload", Leader, Bulk, BODY_LIMIT)
            },
            Self::SecretEnvironment => execution("/worker/v1/secret-environment"),
            Self::Egress => Attributes {
                response_limit: egress_authority::RESPONSE_LIMIT,
                ..post(
                    "/worker/v1/egress",
                    Leader,
                    Bulk,
                    egress_authority::BODY_LIMIT,
                )
            },
            Self::EgressCredential => Attributes {
                response_limit: MAX_CREDENTIAL_BYTES,
                ..post(
                    "/worker/v1/egress-credential",
                    Leader,
                    Bulk,
                    egress_authority::BODY_LIMIT,
                )
            },
            Self::Private => leader("/worker/v1/private"),
            Self::Guest => post("/worker/v1/guest", Leader, Bulk, BODY_LIMIT),
            Self::DirectAttachment => leader("/worker/v1/direct-attachment"),
            Self::Attachments => Attributes {
                response_limit: EXECUTION_BODY_LIMIT,
                ..leader("/worker/v1/attachments")
            },
            Self::Attachment => post("/worker/v1/attachment", Leader, Bulk, BODY_LIMIT),
            Self::WorkspaceData => post("/worker/v1/workspace-data", Leader, Bulk, BODY_LIMIT),
            Self::ProxyRoutes => execution("/proxy/v1/routes"),
            Self::ProxyClose => execution("/proxy/v1/close"),
            Self::ProxyRelay => execution("/proxy/v1/relay"),
            Self::ProxyOutbound => execution("/proxy/v1/outbound"),
        }
    }

    pub(crate) fn path(self) -> &'static str {
        self.attributes().path
    }

    pub(crate) fn method(self) -> Method {
        self.attributes().method
    }

    pub(crate) fn audience(self) -> Audience {
        self.attributes().audience
    }

    pub(crate) fn traffic(self) -> Traffic {
        self.attributes().traffic
    }

    pub(crate) fn request_limit(self) -> usize {
        self.attributes().request_limit
    }

    pub(crate) fn response_limit(self) -> usize {
        self.attributes().response_limit
    }

    // Requests a management peer may send before its transport binding is armed.
    pub(crate) fn binds_peer(self) -> bool {
        matches!(self, Self::Enroll | Self::PeerBinding(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_every_route_parses_from_its_path() {
        let routes = [
            Route::Raft,
            Route::JoinController,
            Route::ControllerArtifact,
            Route::Enroll,
            Route::Identity(Role::Worker),
            Route::Identity(Role::Proxy),
            Route::Renew(Role::Worker),
            Route::Renew(Role::Proxy),
            Route::PeerAuthority(Role::Worker),
            Route::PeerAuthority(Role::Proxy),
            Route::PeerBinding(Role::Worker),
            Route::PeerBinding(Role::Proxy),
            Route::Connect,
            Route::Heartbeat,
            Route::Disconnect,
            Route::Execution,
            Route::Artifact,
            Route::Upload,
            Route::SecretEnvironment,
            Route::Egress,
            Route::EgressCredential,
            Route::Private,
            Route::Guest,
            Route::DirectAttachment,
            Route::Attachments,
            Route::Attachment,
            Route::WorkspaceData,
            Route::ProxyRoutes,
            Route::ProxyClose,
            Route::ProxyRelay,
            Route::ProxyOutbound,
        ];
        for route in routes {
            assert_eq!(Route::parse(route.path()), Some(route));
        }
        assert_eq!(Route::parse("/worker/v1/unknown"), None);
    }
}
