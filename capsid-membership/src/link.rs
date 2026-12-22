use capsid_cluster_protocol::{Call, Link, Route};
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_identity::Membership;
use capsid_model::cluster::Role;
use hyper::upgrade::Upgraded;
use hyper_util::rt::TokioIo;
use serde::Serialize;

use crate::load_membership;

// A running member's connection to its controllers, with the credentials it
// holds at the time of each request.
#[derive(Clone)]
pub struct MemberLink {
    root: StateRoot,

    role: Role,

    link: Link,
}

impl MemberLink {
    pub fn new(root: StateRoot, role: Role) -> Self {
        Self {
            link: Link::new(root.clone()),
            root,
            role,
        }
    }

    pub async fn call<C: Call>(&self, call: &C) -> Result<C::Reply> {
        let membership = load_membership(&self.root, self.role)?;
        self.call_as(&membership, call).await
    }

    pub async fn call_as<C: Call>(&self, membership: &Membership, call: &C) -> Result<C::Reply> {
        self.link
            .call(&membership.cluster, Some(membership.credentials()), call)
            .await
    }

    pub async fn request_bytes(
        &self,
        membership: &Membership,
        route: Route,
        body: &impl Serialize,
    ) -> Result<Vec<u8>> {
        self.link
            .request_bytes(
                &membership.cluster,
                Some(membership.credentials()),
                route,
                body,
            )
            .await
    }

    pub async fn upgrade(
        &self,
        membership: &Membership,
        route: Route,
        protocol: &str,
        body: &impl Serialize,
    ) -> Result<TokioIo<Upgraded>> {
        self.link
            .upgrade(
                &membership.cluster,
                membership.credentials(),
                route,
                protocol,
                body,
            )
            .await
    }
}
