use capsid_core::{
    len_u64,
    units::{KIB, MIB},
};
use capsid_egress::grants::MAX_CREDENTIAL_BYTES;
use capsid_model::cluster::Role;
use hyper::http::Method;

use crate::{MAX_CONTROLLER_BODY_BYTES, MAX_EGRESS_BODY_BYTES, MAX_EXECUTION_BODY_BYTES};

const MAX_BODY_BYTES: u64 = 32 * KIB;

const MAX_EGRESS_REPLY_BYTES: u64 = 2 * MIB;

// A loaded script version: its modules, escaped in JSON, with its vars and
// secrets.
const MAX_GUEST_REPLY_BYTES: u64 = 4 * MIB;

// An upload step carries one extent of at most `CHUNK_BYTES` in base64.
const MAX_UPLOAD_BODY_BYTES: u64 = 2 * MIB;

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

struct Attributes {
    path: &'static str,

    method: Method,

    audience: Audience,

    traffic: Traffic,

    max_request_bytes: u64,

    max_reply_bytes: u64,
}

impl Attributes {
    fn bulk(self) -> Self {
        Self {
            traffic: Traffic::Bulk,
            ..self
        }
    }

    fn requests(self, max_request_bytes: u64) -> Self {
        Self {
            max_request_bytes,
            ..self
        }
    }

    fn replies(self, max_reply_bytes: u64) -> Self {
        Self {
            max_reply_bytes,
            ..self
        }
    }
}

fn leader(path: &'static str) -> Attributes {
    Attributes {
        path,
        method: Method::POST,
        audience: Audience::Leader,
        traffic: Traffic::Control,
        max_request_bytes: MAX_BODY_BYTES,
        max_reply_bytes: MAX_BODY_BYTES,
    }
}

fn query(path: &'static str) -> Attributes {
    Attributes {
        method: Method::GET,
        ..leader(path)
    }
}

fn execution(path: &'static str) -> Attributes {
    leader(path)
        .requests(MAX_EXECUTION_BODY_BYTES)
        .replies(MAX_EXECUTION_BODY_BYTES)
}

fn controller(path: &'static str) -> Attributes {
    Attributes {
        audience: Audience::Controllers,
        ..leader(path)
            .requests(MAX_CONTROLLER_BODY_BYTES)
            .replies(MAX_CONTROLLER_BODY_BYTES)
    }
}

// Each route is written once. Those of `nodes` carry the role of the node
// whose credential they need, worker or proxy, and have a path for each;
// callers build them with `node_role`, so a controller role never reaches them.
macro_rules! routes {
    (
        routes { $($route:ident = $attributes:expr;)* }
        nodes { $($node:ident = $attributes_at:ident($worker:literal, $proxy:literal);)* }
    ) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum Route {
            $($route,)*
            $($node(Role),)*
        }

        impl Route {
            const ALL: &'static [Self] = &[
                $(Self::$route,)*
                $(Self::$node(Role::Worker), Self::$node(Role::Proxy),)*
            ];

            fn attributes(self) -> Attributes {
                match self {
                    $(Self::$route => $attributes,)*
                    $(
                        Self::$node(Role::Proxy) => $attributes_at($proxy),
                        Self::$node(Role::Worker | Role::Controller) => $attributes_at($worker),
                    )*
                }
            }
        }
    };
}

routes! {
    routes {
        Raft = controller("/controller/v1/raft");
        JoinController = controller("/cluster/v1/join-controller");
        ControllerArtifact = controller("/controller/v1/artifact").bulk();
        ControllerKeyring = controller("/controller/v1/keyring");
        EnrollHost = leader("/controller/v1/enroll-host");
        Enroll = leader("/cluster/v1/enroll");
        LateRenewal = leader("/cluster/v1/late-renewal");
        Connect = leader("/worker/v1/connect");
        Heartbeat = leader("/worker/v1/heartbeat");
        Disconnect = leader("/worker/v1/disconnect");
        Execution = execution("/worker/v1/execution");
        Observations = execution("/worker/v1/observations");
        Image = execution("/worker/v1/image");
        Artifact = leader("/worker/v1/artifact").bulk().replies(MAX_EXECUTION_BODY_BYTES);
        Upload = leader("/worker/v1/upload").bulk().requests(MAX_UPLOAD_BODY_BYTES);
        DatasetUpload = leader("/worker/v1/dataset-upload").bulk().requests(MAX_UPLOAD_BODY_BYTES);

        // The blobs of buckets a worker copied, and those it asks whether to
        // keep.
        Blobs = execution("/worker/v1/blobs");

        // A sandbox's or a script's request to the project API, with its body
        // in base64.
        ProjectApi = leader("/worker/v1/project-api")
            .bulk()
            .requests(MAX_UPLOAD_BODY_BYTES)
            .replies(MAX_GUEST_REPLY_BYTES);

        // Takes the connection over for a sandbox's request to the project API
        // that upgrades, such as an exec.
        GuestApi = leader("/worker/v1/guest-api").bulk();
        Egress = leader("/worker/v1/egress")
            .bulk()
            .requests(MAX_EGRESS_BODY_BYTES)
            .replies(MAX_EGRESS_REPLY_BYTES);
        EgressCredential = leader("/worker/v1/egress-credential")
            .bulk()
            .requests(MAX_EGRESS_BODY_BYTES)
            .replies(len_u64(MAX_CREDENTIAL_BYTES));

        // A script host loads a whole script version in one reply, and a
        // function's sandbox sends a whole result.
        Guest = leader("/worker/v1/guest")
            .bulk()
            .requests(MAX_UPLOAD_BODY_BYTES)
            .replies(MAX_GUEST_REPLY_BYTES);
        Edge = leader("/worker/v1/edge")
            .bulk()
            .requests(MAX_UPLOAD_BODY_BYTES)
            .replies(MAX_GUEST_REPLY_BYTES);
        EdgeCertificate = leader("/worker/v1/edge-certificate");
        EdgePass = leader("/worker/v1/edge-pass");

        // Takes the connection over for one request to the API.
        EdgeApi = leader("/worker/v1/edge-api").bulk();
        LogSinks = leader("/worker/v1/log-sinks").replies(MAX_EXECUTION_BODY_BYTES);
        LedgerKey = leader("/worker/v1/ledger-key");
        DirectAttachment = leader("/worker/v1/direct-attachment");
        Attachments = leader("/worker/v1/attachments").replies(MAX_EXECUTION_BODY_BYTES);
        Attachment = leader("/worker/v1/attachment").bulk();
        WorkspaceData = leader("/worker/v1/workspace-data").bulk();
        ProxyRoutes = execution("/proxy/v1/routes");
        ProxyClose = execution("/proxy/v1/close");
        ProxyRelay = execution("/proxy/v1/relay");
        ProxyOutbound = execution("/proxy/v1/outbound");
    }
    nodes {
        Identity = query("/worker/v1/identity", "/proxy/v1/identity");
        Renew = leader("/worker/v1/renew", "/proxy/v1/renew");
        PeerAuthority = leader("/worker/v1/peer-authority", "/proxy/v1/peer-authority");
        PeerBinding = leader("/worker/v1/peer-binding", "/proxy/v1/peer-binding");
    }
}

impl Route {
    pub fn parse(path: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|route| route.path() == path)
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

    pub fn max_request_bytes(self) -> u64 {
        self.attributes().max_request_bytes
    }

    pub fn max_reply_bytes(self) -> u64 {
        self.attributes().max_reply_bytes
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
            assert_eq!(Route::parse(route.path()), Some(*route));
        }
        assert_eq!(Route::parse("/worker/v1/unknown"), None);
    }
}
