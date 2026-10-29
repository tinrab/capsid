//! Cell role ownership of the reusable peer runtime and its private stream connector.

use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use cell_p2p::{
    Config, Identity, Incoming, Management, Runtime,
    local::{Objects, Server},
};
use tokio::{net::TcpStream, sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

use super::{
    Info,
    peers::{BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL},
    present, private_read,
};
use crate::{
    client::Attachment,
    node::{Destination, Ingress},
    versions,
};

mod authority;
#[cfg(test)]
mod tests;
mod worker;
pub(super) use authority::{Origin, with_authority};
pub(super) use worker::Task as WorkerTask;

pub(super) fn configured(root: &Path) -> io::Result<bool> {
    present(&root.join("peer/config.json"))
}

/// Open one selected peer stream through the role-owned private runtime.
pub(super) async fn connect(
    directory: &Path,
    peer: cell_p2p::PeerId,
    protocol: &str,
) -> io::Result<Attachment> {
    let request = cell_p2p::local::Request::Open {
        peer,
        protocol: protocol.into(),
    };
    let mut stream = if protocol == CONTROL_PROTOCOL {
        cell_p2p::local::connect_priority(directory, &request).await
    } else {
        cell_p2p::local::connect(directory, &request).await
    }
    .map_err(io::Error::other)?;
    match cell_p2p::local::receive(&mut stream)
        .await
        .map_err(io::Error::other)?
    {
        cell_p2p::local::Reply::Ok { .. } => Ok(Box::new(cell_p2p::local::Tunnel::new(stream))),
        cell_p2p::local::Reply::Error { message, .. } => Err(io::Error::other(format!(
            "selected libp2p transport: {message}"
        ))),
    }
}

/// Connect to the captured worker route. TLS and operation authority remain with the caller.
pub(super) async fn connect_data(root: &Path, ingress: Ingress) -> io::Result<Attachment> {
    ingress.validate()?;
    if !ingress.available() || ingress.version() != versions::CLUSTER {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "worker data route is unavailable or unsupported",
        ));
    }
    connect_destination(
        Some(&local_directory(root)),
        ingress.destination(),
        DATA_PROTOCOL,
    )
    .await
}

/// Bounds every role's dial so an unreachable destination fails like a refused one.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The one connector for control, bulk, and data streams across roles. TCP destinations
/// dial directly; libp2p destinations open `protocol` through the role-owned peer runtime.
pub(crate) async fn connect_destination(
    directory: Option<&Path>,
    destination: Destination,
    protocol: &str,
) -> io::Result<Attachment> {
    destination.validate()?;
    let connect = async {
        match destination {
            Destination::Tcp { endpoint } => {
                Ok(Box::new(TcpStream::connect(endpoint).await?) as Attachment)
            }
            Destination::Libp2p { peer } => {
                let directory = directory.ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotConnected,
                        "selected libp2p transport has no local peer runtime",
                    )
                })?;
                connect(directory, peer, protocol).await
            }
        }
    };
    tokio::time::timeout(CONNECT_TIMEOUT, connect)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "destination connect timed out"))?
}

/// Cell derives the management domain from the profile: operators choose addresses,
/// peers, relays, and limits; Cell owns its protocols and their priority.
pub(crate) fn normalize_profile(config: &Config) -> io::Result<Config> {
    let mut config = config.clone();
    if config.limits.management_reserved < 2
        || config.limits.management_streams <= config.limits.management_reserved
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cell peer profiles must reserve control capacity and a separate bulk stream permit",
        ));
    }
    let derived = Management {
        domain: "auto".into(),
        protocols: BTreeSet::from([
            CONTROL_PROTOCOL.into(),
            BULK_PROTOCOL.into(),
            DATA_PROTOCOL.into(),
        ]),
        priority_protocols: BTreeSet::from([CONTROL_PROTOCOL.into()]),
    };
    // Retained profiles carry the derived section, possibly bound to a cluster domain.
    config.management = match config.management.take() {
        None => Some(derived),
        Some(management)
            if management.protocols == derived.protocols
                && management.priority_protocols == derived.priority_protocols =>
        {
            Some(management)
        }
        Some(_) => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cell peer profiles derive management protocols; omit the management section",
            ));
        }
    };
    config.validate().map_err(io::Error::other)?;
    if serde_json::to_vec(&config).map_err(io::Error::other)?.len() > 64 * 1024 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cell peer profile exceeds its persistent size limit",
        ));
    }
    Ok(config)
}

pub(super) struct PreparedProfile {
    pub config: Config,
    pub memory: cell_p2p::MemoryReservation,
}

pub(super) fn prepare_profile(
    config: &Config,
    cluster: &Info,
    peer: cell_p2p::PeerId,
    require_data: bool,
) -> io::Result<PreparedProfile> {
    let config = normalize_profile(config)?;
    let mut resolved = config.clone();
    validate_profile(&mut resolved, cluster, peer, require_data)?;
    let memory = resolved.memory_reservation().map_err(io::Error::other)?;
    require_memory(memory)?;
    Ok(PreparedProfile { config, memory })
}

pub(super) fn install_prepared(
    root: &Path,
    identity: &Identity,
    profile: &PreparedProfile,
) -> io::Result<()> {
    let directory = root.join("peer");
    if !present(&directory.join("identity.json"))? {
        identity.persist_new(&directory)?;
    }
    crate::host::atomic_json(&directory.join("config.json"), &profile.config)
}

fn require_memory(memory: cell_p2p::MemoryReservation) -> io::Result<()> {
    let (_, available) = crate::admission::host_memory()?;
    if !crate::admission::Reservations::default().fits_memory(available, memory.memory_mib) {
        return Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "insufficient host memory for peer networking",
        ));
    }
    Ok(())
}

pub(crate) fn configure(root: &Path, config: &Config) -> io::Result<()> {
    let config = normalize_profile(config)?;
    let directory = root.join("peer");
    let retained = configured(root)?;
    let identity = if retained || present(&directory.join("identity.json"))? {
        Identity::load(&directory)?
    } else {
        Identity::generate()
    };
    if config.peers.iter().any(|p| p.id == identity.peer_id()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "local peer identity is listed as a remote peer",
        ));
    }
    let trust = [
        root.join("cluster/identity.json"),
        root.join("cluster/bootstrap.json"),
    ]
    .into_iter()
    .find_map(|path| match present(&path) {
        Ok(true) => Some(private_read::<super::Identity>(&path).map(|v| v.info)),
        Ok(false) => None,
        Err(error) => Some(Err(error)),
    })
    .transpose()?;
    if let Some(cluster) = trust {
        cluster.validate()?;
        if cluster.libp2p != Some(identity.peer_id()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "controller peer key differs from its retained trust record",
            ));
        }
        let mut resolved = config.clone();
        validate_profile(&mut resolved, &cluster, identity.peer_id(), false)?;
    } else if config
        .management
        .as_ref()
        .is_none_or(|m| m.domain != "auto")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "new controller peer profiles require the auto cluster domain",
        ));
    }
    if retained {
        let retained: Config = private_read(&directory.join("config.json"))?;
        if serde_json::to_vec(&retained).map_err(io::Error::other)?
            != serde_json::to_vec(&config).map_err(io::Error::other)?
        {
            return Err(io::Error::other(
                "retained Cell peer profile differs; restart with its original profile",
            ));
        }
        return Ok(());
    }
    if present(&root.join("cluster/identity.json"))?
        || present(&root.join("cluster/bootstrap.json"))?
        || present(&root.join("membership.json"))?
    {
        return Err(io::Error::other(
            "select libp2p before cluster bootstrap or node enrollment",
        ));
    }
    require_memory(config.memory_reservation().map_err(io::Error::other)?)?;
    if !present(&directory.join("identity.json"))? {
        identity.persist_new(&directory)?;
    }
    crate::host::atomic_json(&directory.join("config.json"), &config)
}

pub(crate) fn memory_reservation(root: &Path) -> io::Result<Option<cell_p2p::MemoryReservation>> {
    if !configured(root)? {
        return Ok(None);
    }
    let config: Config = private_read(&root.join("peer/config.json"))?;
    config
        .memory_reservation()
        .map(Some)
        .map_err(io::Error::other)
}

/// A Cell role owns one swarm and one private API. Application handlers remain separate.
pub(super) struct Network {
    data_streams: Option<usize>,
    runtime: Option<Runtime>,
    pub incoming: mpsc::Receiver<Incoming>,
    api: JoinSet<io::Result<()>>,
    stop: CancellationToken,
}

impl Network {
    pub fn reject_incoming(&mut self) {
        let (_, receiver) = mpsc::channel(1);
        let mut incoming = std::mem::replace(&mut self.incoming, receiver);
        let stop = self.stop.clone();
        self.api.spawn(async move {
            loop {tokio::select! {_=stop.cancelled()=>return Ok(()),stream=incoming.recv()=>if stream.is_none(){return Ok(());}}}
        });
    }

    pub fn require_data(&self) -> io::Result<usize> {
        self.data_streams.ok_or_else(||io::Error::new(io::ErrorKind::InvalidInput,"peer ingress requires its data protocol, controller permission, and at least three management stream permits"))
    }

    pub fn peer_id(&self) -> io::Result<cell_p2p::PeerId> {
        Ok(self
            .runtime
            .as_ref()
            .ok_or_else(|| io::Error::other("peer runtime is missing"))?
            .handle()
            .status()
            .peer)
    }

    pub async fn client(root: &Path, cluster: &Info) -> io::Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }
        let directory = local_directory(root);
        let identity = Identity::load(&directory)?;
        let connection = tokio::time::timeout(
            Duration::from_secs(3),
            cell_p2p::local::connect_priority(&directory, &cell_p2p::local::Request::Inspect),
        )
        .await
        .map_err(io::Error::other)?;
        match connection {
            Ok(mut stream) => {
                let reply: cell_p2p::local::Reply = tokio::time::timeout(
                    Duration::from_secs(3),
                    cell_p2p::local::receive(&mut stream),
                )
                .await
                .map_err(io::Error::other)?
                .map_err(io::Error::other)?;
                let cell_p2p::local::Reply::Ok { value } = reply else {
                    return Err(io::Error::other("local peer runtime rejected inspection"));
                };
                if value["status"]["peer"].as_str() != Some(identity.peer_id().to_string().as_str())
                    || value["status"]["management"]["domain"].as_str()
                        != Some(cluster.id.to_string().as_str())
                    || value["status"]["stopped"] != false
                {
                    return Err(io::Error::other(
                        "local peer runtime differs from this node's enrolled transport",
                    ));
                }
                Ok(None)
            }
            Err(cell_p2p::Error::Io(error))
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
            {
                Self::start(root, cluster)
            }
            Err(error) => Err(io::Error::other(error)),
        }
    }

    pub async fn finish<T>(network: Option<Self>, result: io::Result<T>) -> io::Result<T> {
        let cleanup = match network {
            Some(network) => network.shutdown().await,
            None => Ok(()),
        };
        match result {
            Ok(value) => cleanup.map(|()| value),
            Err(error) => {
                if cleanup.is_err() {
                    eprintln!("peer runtime cleanup also failed");
                }
                Err(error)
            }
        }
    }

    pub fn start(root: &Path, cluster: &Info) -> io::Result<Option<Self>> {
        Self::start_with_data(root, cluster, false)
    }

    pub fn start_data(root: &Path, cluster: &Info) -> io::Result<Option<Self>> {
        Self::start_with_data(root, cluster, true)
    }

    fn start_with_data(
        root: &Path,
        cluster: &Info,
        require_data: bool,
    ) -> io::Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }
        let directory = root.join("peer");
        let mut config: Config = private_read(&directory.join("config.json"))?;
        let identity = Identity::load(&directory)?;
        super::peers::check_activation(root, cluster.id, identity.peer_id())?;
        let data_streams =
            validate_profile(&mut config, cluster, identity.peer_id(), require_data)?;
        let memory = config.memory_reservation().map_err(io::Error::other)?;
        let (_, available) = crate::admission::host_memory()?;
        if !crate::admission::Reservations::default().fits_memory(available, memory.memory_mib) {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "insufficient host memory for peer networking",
            ));
        }
        crate::egress::protection::publish(root, [], None)?;
        let mut runtime = Runtime::start(identity, config, None).map_err(io::Error::other)?;
        let handle = runtime.handle();
        let incoming = runtime.take_incoming().map_err(io::Error::other)?;
        let server = Server::bind(handle.clone(), &directory, Objects::default())?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let mut api = JoinSet::new();
        api.spawn(async move {
            let result = server.run(cancelled).await.map_err(io::Error::other);
            handle.cancel();
            result
        });
        Ok(Some(Self {
            data_streams,
            runtime: Some(runtime),
            incoming,
            api,
            stop,
        }))
    }

    pub async fn shutdown(mut self) -> io::Result<()> {
        self.stop.cancel();
        let mut result = Ok(());
        while let Some(joined) = self.api.join_next().await {
            if let Err(error) = joined.map_err(io::Error::other).and_then(|result| result) {
                result = Err(error);
            }
        }
        if let Some(runtime) = self.runtime.take() {
            let stopped = runtime.shutdown().await.map_err(io::Error::other);
            result = result.and(stopped);
        }
        result
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        self.stop.cancel();
        self.api.abort_all();
    }
}

pub(super) async fn incoming(network: &mut Option<Network>) -> Option<Incoming> {
    match network {
        Some(network) => network.incoming.recv().await,
        None => std::future::pending().await,
    }
}

pub(super) fn validate_profile(
    config: &mut Config,
    cluster: &Info,
    peer: cell_p2p::PeerId,
    require_data: bool,
) -> io::Result<Option<usize>> {
    let controller = cluster
        .libp2p
        .ok_or_else(|| io::Error::other("cluster does not select peer management"))?;
    *config = normalize_profile(config)?;
    if config.peers.iter().any(|entry| entry.id == peer) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "local peer identity is listed as a remote peer",
        ));
    }
    let domain = cluster.id.to_string();
    let management = config
        .management
        .as_mut()
        .ok_or_else(|| io::Error::other("cell peer profile has no management domain"))?;
    if management.domain != "auto" && management.domain != domain {
        return Err(io::Error::other(
            "cell peer profile belongs to a different cluster",
        ));
    }
    management.domain = domain;
    if peer != controller
        && !config.peers.iter().any(|peer| {
            peer.id == controller
                && peer.protocols.contains(CONTROL_PROTOCOL)
                && peer.protocols.contains(BULK_PROTOCOL)
        })
    {
        return Err(io::Error::other(
            "cell peer profile does not authorize its enrolled controller",
        ));
    }
    let data_streams = (config
        .management
        .as_ref()
        .is_some_and(|management| management.protocols.contains(DATA_PROTOCOL))
        && config.limits.management_streams > config.limits.management_reserved
        && (peer == controller
            || config
                .peers
                .iter()
                .any(|peer| peer.id == controller && peer.protocols.contains(DATA_PROTOCOL))))
    .then_some(
        config
            .limits
            .management_streams
            .saturating_sub(config.limits.management_reserved),
    );
    if require_data && data_streams.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "peer ingress requires its data protocol, controller permission, and at least three management stream permits",
        ));
    }
    Ok(data_streams)
}

pub(super) fn local_directory(root: &Path) -> PathBuf {
    root.join("peer")
}
