use std::time::{Duration, Instant};

use capsid_cluster_protocol::{AsNode, LateRenewal, Renewal, node_role};
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present, remove_synced};
use capsid_identity::{Certificate, MemberInfo, Membership, SigningRequest};
use capsid_model::{
    RequestId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::reason;
use serde::{Deserialize, Serialize};

use crate::{
    load_membership, lock,
    node::{publish, save_controllers},
    p2p::Network,
    retained, verify,
};

pub const RENEWAL_MARGIN: Duration = Duration::from_secs(3600);

const RENEWAL_RETRY_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingRenewal {
    request: Renewal,

    key: String,
}

// Whether a controller's refusal ends the node's process: it repeats these on
// every retry until an operator changes something.
pub fn fatal(error: &Error) -> bool {
    matches!(
        error.category(),
        Category::PermissionDenied | Category::InvalidInput
    )
}

pub(crate) fn expired(membership: &Membership) -> bool {
    let member = &membership.certificate.member;
    member.expires_at.reached_by(UnixMillis::now())
}

// A running node's membership. It renews the certificate an hour before expiry,
// or sooner when an earlier renewal is still pending, and one that ended as soon
// as a leader answers. A refused renewal is fatal; other failures are kept in
// `error` and retried.
pub struct Renewer {
    root: StateRoot,

    role: Role,

    membership: Membership,

    retry_at: Instant,

    error: Option<String>,
}

impl Renewer {
    pub fn load(root: &StateRoot, role: Role) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            role,
            membership: load_membership(root, role)?,
            retry_at: Instant::now(),
            error: None,
        })
    }

    pub fn membership(&self) -> &Membership {
        &self.membership
    }

    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    pub async fn renew(&mut self) -> Result<&Membership> {
        let expires_at = self.membership.certificate.member.expires_at;
        let due = expires_at.duration_since(UnixMillis::now()) <= RENEWAL_MARGIN
            || present(&self.root.renewal_pending())?;
        if due && Instant::now() >= self.retry_at {
            match renew_locked(&self.root, self.role).await {
                Ok(_) => {
                    self.membership = load_membership(&self.root, self.role)?;
                    self.error = None;
                }
                Err(error) if fatal(&error) => return Err(error),
                Err(error) => {
                    self.error = Some(reason::of(&error));
                    self.retry_at = Instant::now() + RENEWAL_RETRY_INTERVAL;
                }
            }
        }

        if expired(&self.membership) {
            return Err(Error::busy(format!(
                "the node's certificate ended, and no controller renewed it yet: {}",
                self.error.as_deref().unwrap_or("none answered")
            )));
        }
        Ok(&self.membership)
    }

    // Keeps what a leader's answer says of the controllers; one that names none
    // says nothing.
    pub fn save_controllers(&mut self, controllers: &[Endpoint]) -> Result<()> {
        if !controllers.is_empty() {
            save_controllers(&self.root, controllers)?;
            controllers.clone_into(&mut self.membership.cluster.controllers);
        }
        Ok(())
    }
}

pub async fn renew(root: &StateRoot, role: Role) -> Result<MemberInfo> {
    let _lock = lock(root)?;
    let membership = load_membership(root, role)?;
    let network = Network::client(root, &membership.cluster).await?;
    let result = renew_locked(root, role).await;
    Network::finish(network, result).await
}

pub async fn renew_locked(root: &StateRoot, role: Role) -> Result<MemberInfo> {
    if present(&root.recovery_pending())? {
        return Err(Error::conflict(
            "finish pending credential recovery before renewing",
        ));
    }

    let mut membership = load_membership(root, role)?;
    let path = root.renewal_pending();
    let pending = retained(&path, || {
        let key = SigningRequest::generate()?;
        Ok(PendingRenewal {
            request: Renewal {
                request_id: RequestId::new(),
                csr: key.csr,
            },
            key: key.key,
        })
    })?;
    let certificate = request(root, &membership, role, pending.request).await?;
    if certificate.member.node != membership.node()
        || certificate.member.cluster != membership.cluster.id
        || certificate.member.role != role
    {
        return Err(Error::conflict(
            "renewal certificate does not match the enrolled node",
        ));
    }

    membership.key = pending.key;
    membership.certificate = certificate;
    publish(root, &membership, role).await?;
    let result = verify(root, &membership, role).await?;
    capsid_host::atomic_json(&root.membership(), &membership)?;
    remove_synced(&path)?;
    Ok(result)
}

async fn request(
    root: &StateRoot,
    membership: &Membership,
    role: Role,
    renewal: Renewal,
) -> Result<Certificate> {
    let cluster = &membership.cluster;
    if expired(membership) {
        let late = LateRenewal::sign(membership, renewal, UnixMillis::now())?;
        return capsid_cluster_protocol::call(root, cluster, None, &late).await;
    }

    let renewal = AsNode {
        role: node_role(role)?,
        request: &renewal,
    };
    capsid_cluster_protocol::call(root, cluster, Some(membership.credentials()), &renewal).await
}
