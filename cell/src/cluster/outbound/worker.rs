use crate::versions;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::{TcpStream, UnixStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsConnector;
use tokio_util::sync::CancellationToken;

use super::{ALPN, Approval, Registration, RelayTarget, Status, multiplex};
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
                version: versions::CLUSTER,
                session,
            },
        )
        .await?;
        let approved: Approval = read(&mut socket).await?;
        if approved.version != versions::CLUSTER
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
            Some(stream) = streams.recv() => {
                // Completed handlers no longer own capacity, even when stream
                // arrival wins the select over the completion branch.
                while let Some(result) = tasks.try_join_next() {
                    if let Err(error) = result.map_err(io::Error::other).and_then(|value| value) {
                        if errors < 16 { eprintln!("outbound worker stream: {}", error.to_string().chars().take(512).collect::<String>()); }
                        errors = errors.saturating_add(1);
                    }
                }
                if tasks.len() >= multiplex::MAX_STREAMS { continue; }
                let root = root.to_owned();
                let direct = direct.clone();
                let private = private.clone();
                tasks.spawn(async move {
                    // A socketpair retains disconnect observation in existing attachment
                    // code without binding a worker TCP listener or exposing a local port.
                    forward(stream, move |socket| ingress::serve(root, socket, Some(direct), Some(private), None)).await
                });
            }
        }
    };
    tasks.shutdown().await;
    state.send_replace(false);
    result
}

pub(in crate::cluster) async fn forward<T, F>(
    mut stream: T,
    serve: impl FnOnce(UnixStream) -> F,
) -> io::Result<()>
where
    T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    F: Future<Output = io::Result<()>>,
{
    use tokio::io::AsyncWriteExt as _;

    const DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
    let (socket, mut bridge) = UnixStream::pair()?;
    let finished = CancellationToken::new();
    let stop_input = finished.clone();
    let transfer = async move {
        let result = {
            let (mut peer_read, mut peer_write) = tokio::io::split(&mut stream);
            let (mut handler_read, mut handler_write) = bridge.split();
            let incoming = async {
                tokio::select! {
                    _ = stop_input.cancelled() => {},
                    result = tokio::io::copy(&mut peer_read, &mut handler_write) => { result?; },
                }
                handler_write.shutdown().await
            };
            let outgoing = async {
                tokio::io::copy(&mut handler_read, &mut peer_write).await?;
                peer_write.shutdown().await
            };
            tokio::try_join!(incoming, outgoing)
        };
        // Closing the socketpair wakes the attachment owner so it can release its grant.
        drop(bridge);
        drop(stream);
        result.map(|_| ())
    };
    let serving = serve(socket);
    tokio::pin!(transfer, serving);
    tokio::select! {
        result = &mut serving => {
            // Drain the final response without waiting for input from a peer
            // whose operation has ended. A non-reading peer has a finite lease.
            finished.cancel();
            let drained = tokio::time::timeout(DRAIN_TIMEOUT, transfer).await
                .map_err(|_|io::Error::new(io::ErrorKind::TimedOut,"outbound response drain timed out"))?;
            result.and(drained)
        },
        result = &mut transfer => serving.await.and(result),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    #[tokio::test]
    async fn response_drain_releases_a_peer_that_never_reads() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(4),
            forward(transport, |mut socket| async move {
                socket.write_all(&[0x5a; 16 * 1024]).await
            }),
        )
        .await
        .map_err(io::Error::other)?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::TimedOut)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn finished_handler_does_not_wait_for_the_peers_write_half() -> io::Result<()> {
        let (mut client, transport) = tokio::io::duplex(32);
        let server = tokio::time::timeout(
            Duration::from_secs(1),
            forward(transport, |mut socket| async move {
                socket.write_all(b"finished").await
            }),
        );
        let receive = async {
            let mut response = Vec::new();
            client.read_to_end(&mut response).await?;
            Ok::<_, io::Error>(response)
        };
        let (result, response) = tokio::join!(server, receive);
        result.map_err(io::Error::other)??;
        assert_eq!(response?, b"finished");
        Ok(())
    }

    #[tokio::test]
    async fn failed_handler_releases_an_idle_peer_without_waiting_for_eof() -> io::Result<()> {
        let (client, transport) = tokio::io::duplex(32);
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            forward(transport, |_socket| async {
                Err(io::Error::from(io::ErrorKind::InvalidData))
            }),
        )
        .await
        .map_err(io::Error::other)?;
        assert_eq!(
            result.err().map(|error| error.kind()),
            Some(io::ErrorKind::InvalidData)
        );
        drop(client);
        Ok(())
    }

    #[tokio::test]
    async fn short_response_is_forwarded_after_its_handler_finishes() -> io::Result<()> {
        let expected = vec![0x5a; 16 * 1024];
        let response = &expected;
        let (mut client, transport) = tokio::io::duplex(32);
        let server = forward(transport, |mut socket| async move {
            socket.write_all(response).await?;
            socket.shutdown().await
        });
        let receive = async {
            client.shutdown().await?;
            let mut received = Vec::new();
            client.read_to_end(&mut received).await?;
            Ok::<_, io::Error>(received)
        };
        let (server, received) = tokio::join!(server, receive);
        server?;
        assert_eq!(received?, expected);
        Ok(())
    }
}
