use std::{
    num::NonZeroU16,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

use cell_protocol::forwarding;

use super::{
    ALPN,
    credentials::{Configuration, path},
};
use crate::{
    cluster::{now, p2p, pki, private_read},
    domain::{NodeId, WorkloadId},
    error::{Error, Result},
    host,
    net::SESSION_LIFETIME,
    workload::PublicationTarget,
};

const REMOTE_HANDOFF_GRACE: Duration = Duration::from_millis(100);

const REMOTE_STOP_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) struct Client(Option<tokio::runtime::Runtime>);

impl Drop for Client {
    fn drop(&mut self) {
        // The last route can be dropped inside an async task, where a blocking
        // runtime shutdown would panic.
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

impl Client {
    pub fn create() -> Result<Arc<Self>> {
        Ok(Arc::new(Self(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?,
        ))))
    }

    pub fn endpoint(
        self: &Arc<Self>,
        root: &Path,
        workload: WorkloadId,
        target: &PublicationTarget,
        node: NodeId,
    ) -> Result<Remote> {
        let path = path(root, workload, target.attempt);
        let config: Configuration = private_read(&path)?;
        config.validate()?;
        if config.workload != workload
            || config.target != *target
            || config.node != node
            || config.expires <= now()?
        {
            return Err(Error::denied(
                "remote route capability is missing, expired, or belongs to another attempt",
            ));
        }
        Ok(Remote {
            client: Arc::clone(self),
            path,
            workload,
            target: target.clone(),
            node,
            root: root.to_owned(),
        })
    }
}

#[derive(Clone)]
pub(crate) struct Remote {
    client: Arc<Client>,
    path: PathBuf,
    workload: WorkloadId,
    target: PublicationTarget,
    node: NodeId,
    root: PathBuf,
}

impl Remote {
    pub fn connect(&self, port: NonZeroU16, stop: Arc<AtomicBool>) -> Result<UnixStream> {
        let config: Configuration = private_read(&self.path)?;
        config.validate()?;
        if config.workload != self.workload
            || config.target != self.target
            || config.node != self.node
            || config.expires <= now()?
        {
            return Err(Error::denied(
                "remote route capability expired or changed identity",
            ));
        }

        let credential = config
            .ports
            .get(&port)
            .ok_or_else(|| Error::denied("port not authorized by remote route"))?;
        let (socket, bridge) = UnixStream::pair()?;
        bridge.set_nonblocking(true)?;
        socket.set_read_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        socket.set_write_timeout(Some(forwarding::CONNECT_TIMEOUT))?;
        let (send, receive) = mpsc::sync_channel(1);
        let root = self.root.clone();
        let credential = credential.clone();
        let runtime = self
            .client
            .0
            .as_ref()
            .ok_or_else(|| Error::internal("remote route client stopped"))?;
        runtime.spawn(async move {
            let connecting = async {
                let transport = p2p::connect_data(&root, config.ingress).await?;
                pki::connect_worker(
                    &config.cluster,
                    credential.credentials(),
                    config.node,
                    ALPN,
                    transport,
                )
                .await
            };
            let connected = host::with_deadline(
                forwarding::CONNECT_TIMEOUT,
                "worker ingress connection",
                connecting,
            )
            .await
            .map_err(Error::from)
            .flatten();
            match connected {
                Ok(stream) => forward_remote(stream, bridge, send, stop).await,
                Err(error) => {
                    let _ = send.send(Err(error));
                }
            }
        });
        receive
            .recv_timeout(forwarding::CONNECT_TIMEOUT + REMOTE_HANDOFF_GRACE)
            .map_err(|_| Error::timed_out("worker ingress connection timed out"))??;
        Ok(socket)
    }
}

async fn forward_remote(
    mut stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    bridge: UnixStream,
    send: mpsc::SyncSender<Result<()>>,
    stop: Arc<AtomicBool>,
) {
    let Ok(mut bridge) = tokio::net::UnixStream::from_std(bridge) else {
        return;
    };
    if send.send(Ok(())).is_err() {
        return;
    }

    let stopped = async {
        while !stop.load(Ordering::Acquire) {
            tokio::time::sleep(REMOTE_STOP_INTERVAL).await;
        }
    };
    tokio::select! {
        () = stopped => {}
        () = tokio::time::sleep(SESSION_LIFETIME) => {}
        _ = tokio::io::copy_bidirectional(&mut stream, &mut bridge) => {}
    }
}
