use std::{
    collections::{BTreeMap, HashMap},
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use capsid_core::sync::lock;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::{oneshot, watch},
    time,
};

use crate::upstream::Upstream;

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

// The addresses that the edge has in common with other edges: who is connected
// at them, and whether it could serve them.
#[derive(Clone)]
pub struct SharedAddresses {
    port: u16,
    acme: bool,
    upstream: Arc<dyn Upstream>,
    addresses: Arc<Mutex<BTreeMap<IpAddr, Arc<Address>>>>,
    // Connections of the edge to itself, by the address they come from.
    probes: Arc<Mutex<HashMap<SocketAddr, oneshot::Sender<()>>>>,
}

#[derive(Default)]
struct Address {
    connections: AtomicU64,
    leaving: watch::Sender<bool>,
}

impl SharedAddresses {
    pub(crate) fn new(port: u16, acme: bool, upstream: Arc<dyn Upstream>) -> Self {
        Self {
            port,
            acme,
            upstream,
            addresses: Arc::default(),
            probes: Arc::default(),
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    // Takes the shared addresses of the edge, and whether their clients are to
    // go to another edge.
    pub fn follow(&self, wanted: &BTreeMap<IpAddr, bool>) {
        let mut addresses = lock(&self.addresses);
        addresses.retain(|address, _| wanted.contains_key(address));
        for (address, leaving) in wanted {
            addresses
                .entry(*address)
                .or_default()
                .leaving
                .send_if_modified(|held| {
                    let changed = held != leaving;
                    *held = *leaving;
                    changed
                });
        }
    }

    // The connections open at an address, upgraded ones included.
    pub fn connections(&self, address: IpAddr) -> u64 {
        lock(&self.addresses)
            .get(&address)
            .map_or(0, |address| address.connections.load(Ordering::Relaxed))
    }

    // Whether the edge has the certificates that its routes need, at least the
    // ones it started with.
    pub fn has_certificates(&self) -> bool {
        !self.acme
            || self.upstream.table().borrow().certificates.is_empty()
            || !self.upstream.certificates().borrow().is_empty()
    }

    // Whether the edge takes a connection to `address`. The kernel would accept
    // one for an edge that hangs.
    pub async fn accepts(&self, address: IpAddr) -> bool {
        time::timeout(PROBE_TIMEOUT, self.probe(address))
            .await
            .is_ok_and(|probed| probed.is_ok())
    }

    async fn probe(&self, address: IpAddr) -> io::Result<()> {
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        socket.bind((address, 0).into())?;
        let (taken, seen) = oneshot::channel();
        let probe = Probe {
            probes: &self.probes,
            address: socket.local_addr()?,
        };
        lock(probe.probes).insert(probe.address, taken);
        let _stream = socket.connect((address, self.port).into()).await?;
        // Nobody drops the sender before it is used.
        let _ = seen.await;
        Ok(())
    }

    // The next connection of a client, with the client's address.
    pub(crate) async fn accept(
        &self,
        listener: &TcpListener,
    ) -> io::Result<(TcpStream, SocketAddr)> {
        loop {
            let (stream, address) = listener.accept().await?;
            let address = SocketAddr::new(address.ip().to_canonical(), address.port());
            let Some(probe) = lock(&self.probes).remove(&address) else {
                return Ok((stream, address));
            };
            // The probe may have given up.
            let _ = probe.send(());
        }
    }

    // Counts a connection, if it is to a shared address.
    pub(crate) fn enter(&self, stream: &TcpStream) -> Option<Visit> {
        let address = stream.local_addr().ok()?.ip().to_canonical();
        let address = Arc::clone(lock(&self.addresses).get(&address)?);
        address.connections.fetch_add(1, Ordering::Relaxed);
        Some(Visit(address))
    }
}

struct Probe<'a> {
    probes: &'a Mutex<HashMap<SocketAddr, oneshot::Sender<()>>>,
    address: SocketAddr,
}

impl Drop for Probe<'_> {
    fn drop(&mut self) {
        lock(self.probes).remove(&self.address);
    }
}

// One connection at a shared address.
pub(crate) struct Visit(Arc<Address>);

impl Visit {
    pub(crate) fn leaving(&self) -> watch::Receiver<bool> {
        self.0.leaving.subscribe()
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        self.0.connections.fetch_sub(1, Ordering::Relaxed);
    }
}

// A client's connection, which counts as open until the socket closes, also
// after an upgrade.
pub(crate) struct Visiting {
    pub stream: TcpStream,
    pub visit: Option<Visit>,
}

impl AsyncRead for Visiting {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(context, buffer)
    }
}

impl AsyncWrite for Visiting {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(context, buffer)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(context)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}
