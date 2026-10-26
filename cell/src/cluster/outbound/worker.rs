use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpStream, UnixStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use super::{ALPN, Approval, Registration, RelayTarget, Status, VERSION, multiplex};
use crate::cluster::attachments::direct::{read, write};
use crate::cluster::{ingress, pki, sessions::Session, worker::load_membership};
use crate::host;

pub(in crate::cluster) struct Task {
    connected: watch::Receiver<bool>,
    stop: CancellationToken,
    task: JoinHandle<io::Result<()>>,
}

impl Drop for Task {
    fn drop(&mut self) {
        self.stop.cancel();
        self.task.abort();
    }
}

impl Task {
    pub(in crate::cluster) fn start(
        root: PathBuf,
        relay: RelayTarget,
        direct: crate::cluster::attachments::direct::worker::Context,
        private: watch::Receiver<Option<Session>>,
    ) -> io::Result<Self> {
        host::atomic_json(
            &root.join("outbound-status.json"),
            &Status {
                relay,
                relay_agent: None,
                session: None,
                connected: false,
                error: None,
            },
        )?;
        let (state, connected) = watch::channel(false);
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let task = tokio::spawn(run(root, relay, direct, private, state, cancelled));
        Ok(Self {
            connected,
            stop,
            task,
        })
    }

    pub(in crate::cluster) fn connected(&self) -> io::Result<bool> {
        if self.task.is_finished() {
            return Err(io::Error::other("outbound worker task stopped"));
        }
        Ok(*self.connected.borrow())
    }

    pub(in crate::cluster) async fn shutdown(mut self) -> io::Result<()> {
        self.stop.cancel();
        (&mut self.task).await.map_err(io::Error::other)?
    }
}

async fn run(
    root: PathBuf,
    relay: RelayTarget,
    direct: crate::cluster::attachments::direct::worker::Context,
    private: watch::Receiver<Option<Session>>,
    state: watch::Sender<bool>,
    stop: CancellationToken,
) -> io::Result<()> {
    let mut current = direct.current.clone();
    let mut delay = Duration::from_millis(100);
    let mut failures = 0usize;
    let mut last_error = None;
    loop {
        let selected = *current.borrow_and_update();
        host::atomic_json(
            &root.join("outbound-status.json"),
            &Status {
                relay,
                relay_agent: None,
                session: selected,
                connected: false,
                error: last_error.clone(),
            },
        )?;
        let Some(session) = selected else {
            tokio::select! {
                _ = stop.cancelled() => return Ok(()),
                result = current.changed() => { result.map_err(io::Error::other)?; continue; }
            }
        };
        let started = std::time::Instant::now();
        let result = connection(
            &root,
            relay,
            session,
            direct.clone(),
            private.clone(),
            &state,
            &stop,
        )
        .await;
        state.send_replace(false);
        let error = result
            .err()
            .map(|error| error.to_string().chars().take(512).collect::<String>());
        if let Some(error) = &error {
            if failures < 32 {
                eprintln!(
                    "outbound connection ended after {} ms: {error}",
                    started.elapsed().as_millis()
                );
            }
            failures = failures.saturating_add(1);
        }
        last_error.clone_from(&error);
        host::atomic_json(
            &root.join("outbound-status.json"),
            &Status {
                relay,
                relay_agent: None,
                session: Some(session),
                connected: false,
                error,
            },
        )?;
        if stop.is_cancelled() {
            return Ok(());
        }
        if started.elapsed() >= Duration::from_secs(3) {
            delay = Duration::from_millis(100);
        }
        let jitter = Duration::from_millis(u64::from(uuid::Uuid::new_v4().as_bytes()[0]));
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            result = current.changed() => { result.map_err(io::Error::other)?; },
            _ = tokio::time::sleep(delay + jitter) => {},
        }
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}

async fn connection(
    root: &std::path::Path,
    relay: RelayTarget,
    session: Session,
    direct: crate::cluster::attachments::direct::worker::Context,
    private: watch::Receiver<Option<Session>>,
    state: &watch::Sender<bool>,
    stop: &CancellationToken,
) -> io::Result<()> {
    let member = load_membership(root)?;
    let mut config = pki::client(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
    )?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    let name = rustls::pki_types::ServerName::try_from(pki::proxy_name(relay.node))
        .map_err(io::Error::other)?;
    let handshake = async {
        let socket = TcpStream::connect(std::net::SocketAddr::from(relay.endpoint)).await?;
        super::configure_socket(&socket)?;
        let mut socket = TlsConnector::from(Arc::new(config))
            .connect(name, socket)
            .await?;
        if socket.get_ref().1.alpn_protocol() != Some(ALPN) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "outbound relay ALPN mismatch",
            ));
        }
        write(
            &mut socket,
            &Registration {
                version: VERSION,
                session,
            },
        )
        .await?;
        let approved: Approval = read(&mut socket).await?;
        if approved.version != VERSION
            || approved.relay != relay.node
            || approved.session != session
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "outbound relay registration changed identity",
            ));
        }
        Ok::<_, io::Error>((socket, approved.relay_agent))
    };
    let mut current = direct.current.clone();
    if *current.borrow_and_update() != Some(session) {
        return Err(io::ErrorKind::NotConnected.into());
    }
    let (socket, relay_agent) = tokio::select! {
        _ = stop.cancelled() => return Ok(()),
        _ = current.changed() => return Err(io::ErrorKind::ConnectionAborted.into()),
        result = tokio::time::timeout(Duration::from_secs(3), handshake) => result.map_err(io::Error::other)??,
    };
    let (_handle, mut streams, driver) = multiplex::channel();
    let driver = driver.run(socket, yamux::Mode::Client);
    tokio::pin!(driver);
    let mut tasks = JoinSet::new();
    let mut errors = 0usize;
    state.send_replace(true);
    host::atomic_json(
        &root.join("outbound-status.json"),
        &Status {
            relay,
            relay_agent: Some(relay_agent),
            session: Some(session),
            connected: true,
            error: None,
        },
    )?;
    let result = loop {
        tokio::select! {
            _ = stop.cancelled() => break Ok(()),
            _ = current.changed() => break Err(io::ErrorKind::ConnectionAborted.into()),
            result = &mut driver => break result,
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = result.map_err(io::Error::other).and_then(|value|value) {
                    if errors < 16 { eprintln!("outbound worker stream: {}", error.to_string().chars().take(512).collect::<String>()); }
                    errors = errors.saturating_add(1);
                }
            },
            Some(mut stream) = streams.recv() => {
                if tasks.len() >= multiplex::MAX_STREAMS { continue; }
                let root = root.to_owned();
                let direct = direct.clone();
                let private = private.clone();
                tasks.spawn(async move {
                    // A socketpair retains disconnect observation in existing attachment
                    // code without binding a worker TCP listener or exposing a local port.
                    let (socket, mut bridge) = UnixStream::pair()?;
                    let transfer = async move {
                        let result = tokio::io::copy_bidirectional_with_sizes(&mut bridge, &mut stream, 8192, 8192).await;
                        // Closing the socketpair wakes the attachment owner. Let it
                        // release its controller grant before this task finishes.
                        drop(bridge);
                        drop(stream);
                        result.map(|_| ())
                    };
                    let serving = ingress::serve(root, socket, Some(direct), Some(private));
                    tokio::pin!(transfer, serving);
                    tokio::select! {
                        result = &mut serving => result,
                        result = &mut transfer => serving.await.and(result),
                    }
                });
            }
        }
    };
    tasks.shutdown().await;
    state.send_replace(false);
    result
}
