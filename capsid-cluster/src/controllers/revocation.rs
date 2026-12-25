use std::{sync::Arc, time::Duration};

use capsid_attachment::Broker;
use capsid_authority::Authority;
use capsid_cluster_registry::Registry;
use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
};
use capsid_identity::Identity;
use capsid_model::{cluster::Role, time::UnixMillis};
use tokio::time;

use crate::transport::Operations;

const REVOCATION_INTERVAL: Duration = Duration::from_secs(2);

// The leader ends the attachments of a node when it revokes it. The other
// controllers, which keep those that clients opened through them, read it from
// their copy of the registry.
pub(crate) async fn run(
    authority: Authority,
    identity: Arc<Identity>,
    operations: Operations,
    attachments: Arc<Broker>,
) {
    let mut failure = Repeated::at(Level::Warning);
    loop {
        let (authority, identity) = (authority.clone(), Arc::clone(&identity));
        let listed = operations
            .run(
                move || match Registry::open_existing(&authority, identity)? {
                    Some(registry) => registry.list_revoked(UnixMillis::now()),
                    None => Ok(Vec::new()),
                },
            )
            .await;
        for revoked in listed.iter().flatten() {
            if revoked.role == Role::Worker {
                attachments.revoke_node(revoked.node);
            }
        }

        failure.update(
            "revoked nodes",
            listed.err().map(|error| error.report().to_string()),
        );
        time::sleep(REVOCATION_INTERVAL).await;
    }
}
