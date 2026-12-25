use std::{sync::Arc, time::Duration};

use capsid_authority::Authority;
use capsid_cluster_protocol::Route;
use capsid_core::{
    ErrorReport as _,
    diagnostic::{self, Level, Repeated},
};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Keyring, SealingKey},
};
use capsid_identity::Identity;
use capsid_store::ControllerStore;
use tokio::{task, time};
use zeroize::Zeroizing;

use crate::controllers::{ControllerConnections, controller_address};

const UNSEAL_INTERVAL: Duration = Duration::from_secs(2);

// The root key, for a controller of the cluster that asks while this one is
// unsealed.
pub(crate) fn serve(keyring: &Keyring) -> Result<Vec<u8>> {
    Ok(keyring.root()?.expose().to_vec())
}

// While this controller is sealed, asks the others for the root key and keeps
// the first that opens the keyring.
pub(crate) async fn run(
    root: StateRoot,
    authority: Authority,
    connections: Arc<ControllerConnections>,
    keyring: Keyring,
) {
    let mut failure = Repeated::at(Level::Warning);
    loop {
        if keyring.is_sealed() {
            let unsealed = unseal(&root, &authority, &connections, &keyring).await;
            failure.update(
                "keyring",
                unsealed.err().map(|error| error.report().to_string()),
            );
        }

        time::sleep(UNSEAL_INTERVAL).await;
    }
}

async fn unseal(
    root: &StateRoot,
    authority: &Authority,
    connections: &ControllerConnections,
    keyring: &Keyring,
) -> Result<()> {
    let (initialized, peers) = {
        let authority = authority.clone();
        task::spawn_blocking(move || -> Result<_> {
            let store = ControllerStore::open(&authority)?;
            Ok((store.keyring_initialized()?, store.peer_addresses()))
        })
        .await??
    };
    if !initialized {
        return Ok(());
    }

    if peers.is_empty() {
        return Err(Error::busy(
            "the keyring is sealed; run `capsid keyring unseal` with its shares, or start the daemon with its --seal-file",
        ));
    }

    let identity = Identity::load(root)?;
    let mut reports = Vec::new();
    for peer in &peers {
        match fetch(authority, connections, &identity, peer).await {
            Ok(candidate) => {
                keyring.unseal(candidate);
                diagnostic::info!("unsealed the keyring from controller {peer}");
                return Ok(());
            }
            Err(error) => reports.push(format!("{peer}: {}", error.report())),
        }
    }
    Err(Error::busy(format!(
        "no controller unsealed the keyring ({})",
        reports.join("; ")
    )))
}

async fn fetch(
    authority: &Authority,
    connections: &ControllerConnections,
    identity: &Identity,
    peer: &str,
) -> Result<SealingKey> {
    let bytes = Zeroizing::new(
        connections
            .request(
                identity,
                controller_address(peer)?,
                Route::ControllerKeyring,
                &(),
            )
            .await?,
    );
    let candidate = SealingKey::from_bytes(&bytes)?;
    let authority = authority.clone();
    task::spawn_blocking(move || -> Result<SealingKey> {
        ControllerStore::open(&authority)?.verify_root(&candidate)?;
        Ok(candidate)
    })
    .await?
}
