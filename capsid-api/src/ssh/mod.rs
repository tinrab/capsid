mod certificate;
mod connection;
mod forward;
mod sftp;
mod shell;

use std::{net::SocketAddr, sync::Arc, time::Duration};

use capsid_authority::Leadership;
use capsid_core::{ErrorReport, diagnostic};
use capsid_error::Result;
use capsid_identity::ssh as keys;
use russh::{
    MethodKind, MethodSet,
    keys::PrivateKey,
    server::{self, Config},
};
use ssh_key::private::Ed25519Keypair;
use tokio::{net::TcpListener, time};
use tokio_util::sync::CancellationToken;

use crate::{
    ApiState,
    control::ssh::HostKey,
    ssh::{certificate::Presented, connection::Connection},
    tokens::AuthorizeSsh,
};

// The subsystem that serves a sandbox's files.
const SFTP: &str = "sftp";

// How often a gateway asks again for the host key the leader makes once the
// keyring is open.
const HOST_KEY_POLL: Duration = Duration::from_secs(1);

// How long a refused authentication takes, so that a refusal tells nothing
// by its timing.
const AUTH_REJECTION_TIME: Duration = Duration::from_secs(1);

// How long the gateway waits before accepting again after the listener
// failed, such as when the process is out of descriptors.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

// What every connection of one gateway shares.
pub(crate) struct Gateway {
    state: ApiState,

    leadership: Leadership,
}

// The caller a certificate acts as for one channel, and its sandbox's ID.
pub(crate) struct Authorized {
    pub state: ApiState,

    pub instance: String,
}

impl Gateway {
    // Checks the certificate's principals against the sandbox again; a
    // follower first catches up with the leader, so a revoked grant stops the
    // next channel on every controller.
    async fn authorize(&self, presented: &Presented, login: &str) -> Result<Authorized> {
        self.leadership.read_index().await?;
        let session = self
            .state
            .controller
            .call(AuthorizeSsh {
                signing_key: presented.signing_key.clone(),
                principals: presented.principals.clone(),
                login: login.to_owned(),
            })
            .await?;
        self.state.rates.admit(&session.caller)?;
        Ok(Authorized {
            state: ApiState {
                caller: Some(Arc::new(session.caller)),
                ..self.state.clone()
            },
            instance: session.instance,
        })
    }
}

// Serves SSH at `address` once the cluster has a host key, until `stop`.
pub(crate) async fn serve(
    address: SocketAddr,
    state: ApiState,
    leadership: Leadership,
    stop: CancellationToken,
) {
    let key = tokio::select! {
        key = host_key(&state) => key,
        () = stop.cancelled() => return,
    };
    let key = match key {
        Ok(key) => key,
        Err(error) => {
            diagnostic::error!("SSH gateway host key: {}", error.report());
            return;
        }
    };
    let config = Arc::new(Config {
        keys: vec![key],
        methods: MethodSet::from(&[MethodKind::PublicKey][..]),
        auth_rejection_time: AUTH_REJECTION_TIME,
        ..Config::default()
    });
    let listener = match TcpListener::bind(address).await {
        Ok(listener) => listener,
        Err(error) => {
            diagnostic::error!("SSH gateway on {address}: {}", error.report());
            return;
        }
    };
    diagnostic::info!("SSH gateway listening on {address}");
    let gateway = Arc::new(Gateway { state, leadership });
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            () = stop.cancelled() => return,
        };
        let (socket, peer) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                diagnostic::warning!("SSH gateway accept: {}", error.report());
                time::sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        let handler = Connection::new(Arc::clone(&gateway), peer);
        let config = Arc::clone(&config);
        tokio::spawn(async move {
            // A client that leaves or fails its handshake ends only its own
            // connection.
            if let Ok(session) = server::run_stream(config, socket, handler).await {
                let _ = session.await;
            }
        });
    }
}

async fn host_key(state: &ApiState) -> Result<PrivateKey> {
    loop {
        if let Some(stored) = state.controller.call(HostKey).await? {
            return private_key(stored.key.expose());
        }

        time::sleep(HOST_KEY_POLL).await;
    }
}

fn private_key(pkcs8: &[u8]) -> Result<PrivateKey> {
    let seed = keys::seed(pkcs8)?;
    Ok(PrivateKey::from(Ed25519Keypair::from_seed(&seed)))
}
