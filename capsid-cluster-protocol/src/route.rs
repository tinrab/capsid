use capsid_egress::grants::MAX_CREDENTIAL_BYTES;
use capsid_model::cluster::Role;
use hyper::http::Method;

use crate::{
    BODY_LIMIT, CONTROLLER_BODY_LIMIT, EGRESS_BODY_LIMIT, EGRESS_RESPONSE_LIMIT,
    EXECUTION_BODY_LIMIT, GUEST_RESPONSE_LIMIT, UPLOAD_BODY_LIMIT,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Traffic {
    Control,

    // Guest-driven authority work shares the bounded bulk pool so it cannot consume
    // the peer runtime's reserved heartbeat and lifecycle-control stream capacity.
    Bulk,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Audience {
    Controllers,
    Leader,
}

// Node-credential routes carry the node role (worker or proxy); callers build
// them with `node_role`, so a controller role never reaches them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    Raft,
    JoinController,
    ControllerArtifact,
    ControllerKeyring,
    EnrollHost,
    Enroll,
    Identity(Role),
    Renew(Role),
    PeerAuthority(Role),
    PeerBinding(Role),
    Connect,
    Heartbeat,
    Disconnect,
    Execution,
    Observations,
    Image,
    Artifact,
    Upload,
    DatasetUpload,
    Blobs,
    ProjectApi,
    GuestApi,
    Egress,
    EgressCredential,
    Guest,
    Edge,
    EdgeCertificate,
    EdgePass,
    EdgeApi,
    LogSinks,
    LedgerKey,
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
    post(path, Audience::Controllers, traffic, CONTROLLER_BODY_LIMIT)
}

const fn by_role(role: Role, worker: &'static str, proxy: &'static str) -> &'static str {
    match role {
        Role::Proxy => proxy,
        Role::Worker | Role::Controller => worker,
    }
}

impl Route {
    const ALL: [Self; 43] = [
        Self::Raft,
        Self::JoinController,
        Self::ControllerArtifact,
        Self::ControllerKeyring,
        Self::EnrollHost,
        Self::Enroll,
        Self::Identity(Role::Worker),
        Self::Identity(Role::Proxy),
        Self::Renew(Role::Worker),
        Self::Renew(Role::Proxy),
        Self::PeerAuthority(Role::Worker),
        Self::PeerAuthority(Role::Proxy),
        Self::PeerBinding(Role::Worker),
        Self::PeerBinding(Role::Proxy),
        Self::Connect,
        Self::Heartbeat,
        Self::Disconnect,
        Self::Execution,
        Self::Observations,
        Self::Image,
        Self::Artifact,
        Self::Upload,
        Self::DatasetUpload,
        Self::Blobs,
        Self::ProjectApi,
        Self::GuestApi,
        Self::Egress,
        Self::EgressCredential,
        Self::Guest,
        Self::Edge,
        Self::EdgeCertificate,
        Self::EdgePass,
        Self::EdgeApi,
        Self::LogSinks,
        Self::LedgerKey,
        Self::DirectAttachment,
        Self::Attachments,
        Self::Attachment,
        Self::WorkspaceData,
        Self::ProxyRoutes,
        Self::ProxyClose,
        Self::ProxyRelay,
        Self::ProxyOutbound,
    ];

    pub fn parse(path: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|route| route.path() == path)
    }

    fn attributes(self) -> Attributes {
        use Audience::Leader;
        use Traffic::{Bulk, Control};

        match self {
            Self::Raft => controller("/controller/v1/raft", Control),
            Self::JoinController => controller("/cluster/v1/join-controller", Control),
            Self::ControllerArtifact => controller("/controller/v1/artifact", Bulk),
            Self::ControllerKeyring => controller("/controller/v1/keyring", Control),
            Self::EnrollHost => leader("/controller/v1/enroll-host"),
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
            Self::Observations => execution("/worker/v1/observations"),
            Self::Image => execution("/worker/v1/image"),
            Self::Artifact => Attributes {
                response_limit: EXECUTION_BODY_LIMIT,
                ..post("/worker/v1/artifact", Leader, Bulk, BODY_LIMIT)
            },
            Self::Upload => Attributes {
                request_limit: UPLOAD_BODY_LIMIT,
                ..post("/worker/v1/upload", Leader, Bulk, BODY_LIMIT)
            },
            Self::DatasetUpload => Attributes {
                request_limit: UPLOAD_BODY_LIMIT,
                ..post("/worker/v1/dataset-upload", Leader, Bulk, BODY_LIMIT)
            },
            // The blobs of buckets a worker copied, and those it asks whether
            // to keep.
            Self::Blobs => Attributes {
                response_limit: EXECUTION_BODY_LIMIT,
                ..post("/worker/v1/blobs", Leader, Control, EXECUTION_BODY_LIMIT)
            },
            // A sandbox's or a script's request to the project API, with its
            // body in base64.
            Self::ProjectApi => Attributes {
                request_limit: UPLOAD_BODY_LIMIT,
                response_limit: GUEST_RESPONSE_LIMIT,
                ..post("/worker/v1/project-api", Leader, Bulk, BODY_LIMIT)
            },
            // Takes the connection over for a sandbox's request to the project
            // API that upgrades, such as an exec.
            Self::GuestApi => post("/worker/v1/guest-api", Leader, Bulk, BODY_LIMIT),
            Self::Egress => Attributes {
                response_limit: EGRESS_RESPONSE_LIMIT,
                ..post("/worker/v1/egress", Leader, Bulk, EGRESS_BODY_LIMIT)
            },
            Self::EgressCredential => Attributes {
                response_limit: MAX_CREDENTIAL_BYTES,
                ..post(
                    "/worker/v1/egress-credential",
                    Leader,
                    Bulk,
                    EGRESS_BODY_LIMIT,
                )
            },
            // A script host loads a whole script version in one reply, and a
            // function's sandbox sends a whole result.
            Self::Guest => Attributes {
                response_limit: GUEST_RESPONSE_LIMIT,
                ..post("/worker/v1/guest", Leader, Bulk, UPLOAD_BODY_LIMIT)
            },
            Self::Edge => Attributes {
                response_limit: GUEST_RESPONSE_LIMIT,
                ..post("/worker/v1/edge", Leader, Bulk, UPLOAD_BODY_LIMIT)
            },
            Self::EdgeCertificate => leader("/worker/v1/edge-certificate"),
            Self::EdgePass => leader("/worker/v1/edge-pass"),
            // Takes the connection over for one request to the API.
            Self::EdgeApi => post("/worker/v1/edge-api", Leader, Bulk, BODY_LIMIT),
            Self::LogSinks => Attributes {
                response_limit: EXECUTION_BODY_LIMIT,
                ..leader("/worker/v1/log-sinks")
            },
            Self::LedgerKey => leader("/worker/v1/ledger-key"),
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

    pub fn path(self) -> &'static str {
        self.attributes().path
    }

    pub fn method(self) -> Method {
        self.attributes().method
    }

    pub fn audience(self) -> Audience {
        self.attributes().audience
    }

    pub fn traffic(self) -> Traffic {
        self.attributes().traffic
    }

    pub fn request_limit(self) -> usize {
        self.attributes().request_limit
    }

    pub fn response_limit(self) -> usize {
        self.attributes().response_limit
    }

    // Requests a management peer may send before its transport binding is armed.
    pub fn binds_peer(self) -> bool {
        matches!(self, Self::Enroll | Self::PeerBinding(_))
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
