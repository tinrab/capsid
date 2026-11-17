mod authority;
mod worker;

use std::{
    collections::BTreeSet,
    future, io, mem,
    path::{Path, PathBuf},
    time::Duration,
};

pub(crate) use authority::{Origin, with_authority};
use cell_model::ClusterId;
use cell_p2p::{Config, Identity, Incoming, LocalServer, Management, PeerId, Runtime};
use serde::Deserialize;
use tokio::{net::TcpStream, sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;
pub(crate) use worker::PeerIngress;

use super::{
    Info,
    peers::{BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL},
    present, private_read,
};
use crate::{
    client::Attachment,
    diagnostic,
    error::{Error, Result},
    host::{self, StateLayout},
    netns::protection,
    node::{Ingress, NodeAddress},
    versions,
    worker::admission::{self, Reservations},
};

pub(crate) fn configured(root: &Path) -> Result<bool> {
    present(&root.join("peer/config.json"))
}

pub(crate) async fn connect(directory: &Path, peer: PeerId, protocol: &str) -> Result<Attachment> {
    let request = cell_p2p::LocalRequest::Open {
        peer,
        protocol: protocol.into(),
    };
    let mut stream = if protocol == CONTROL_PROTOCOL {
        cell_p2p::connect_control(directory, &request).await
    } else {
        cell_p2p::connect_local(directory, &request).await
    }?;
    match cell_p2p::receive_local(&mut stream).await? {
        cell_p2p::LocalReply::Ok { .. } => Ok(Box::new(cell_p2p::Tunnel::new(stream))),
        cell_p2p::LocalReply::Error { message, .. } => Err(Error::internal(format!(
            "selected libp2p transport: {message}"
        ))),
    }
}

pub(crate) async fn connect_data(root: &Path, ingress: Ingress) -> Result<Attachment> {
    ingress.validate()?;
    if !ingress.available() || ingress.version() != versions::CLUSTER_PROTOCOL {
        return Err(Error::busy(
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

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

const LOCAL_TIMEOUT: Duration = Duration::from_secs(3);

const DATA_UNAVAILABLE: &str = "peer ingress requires its data protocol, controller permission, and at least three management stream permits";

pub(crate) async fn connect_destination(
    directory: Option<&Path>,
    destination: NodeAddress,
    protocol: &str,
) -> Result<Attachment> {
    destination.validate()?;
    let connect = async {
        match destination {
            NodeAddress::Tcp { endpoint } => {
                Ok(Box::new(TcpStream::connect(endpoint).await?) as Attachment)
            }
            NodeAddress::Libp2p { peer } => {
                let directory = directory.ok_or_else(|| {
                    Error::busy("selected libp2p transport has no local peer runtime")
                })?;
                connect(directory, peer, protocol).await
            }
        }
    };
    tokio::time::timeout(CONNECT_TIMEOUT, connect)
        .await
        .map_err(|_| Error::timed_out("destination connect timed out"))?
}

pub(crate) fn normalize_profile(config: &Config) -> Result<Config> {
    let mut config = config.clone();
    if config.limits.management_reserved < 2
        || config.limits.management_streams <= config.limits.management_reserved
    {
        return Err(Error::invalid(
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
            return Err(Error::invalid(
                "cell peer profiles derive management protocols; omit the management section",
            ));
        }
    };
    config.validate()?;
    if serde_json::to_vec(&config)?.len() > 64 * 1024 {
        return Err(Error::invalid(
            "cell peer profile exceeds its persistent size limit",
        ));
    }
    Ok(config)
}

pub(crate) struct PreparedProfile {
    pub config: Config,
    pub memory: cell_p2p::MemoryReservation,
}

// Whether a node's peer runtime must also carry data streams for its workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PeerTraffic {
    Control,
    Data,
}

pub(crate) fn prepare_profile(
    config: &Config,
    cluster: &Info,
    peer: PeerId,
    traffic: PeerTraffic,
) -> Result<PreparedProfile> {
    let config = normalize_profile(config)?;
    let mut resolved = config.clone();
    normalize_peer_profile(&mut resolved, cluster, peer, traffic)?;
    let memory = resolved.memory_reservation()?;
    require_memory(memory)?;
    Ok(PreparedProfile { config, memory })
}

pub(crate) fn install_prepared(
    root: &Path,
    identity: &Identity,
    profile: &PreparedProfile,
) -> Result<()> {
    let directory = root.join("peer");
    if !present(&directory.join("identity.json"))? {
        identity.persist_new(&directory)?;
    }
    Ok(host::atomic_json(
        &directory.join("config.json"),
        &profile.config,
    )?)
}

fn require_memory(memory: cell_p2p::MemoryReservation) -> Result<()> {
    let available = admission::host_memory()?.available_mib;
    if !Reservations::default().fits_memory(available, memory.memory_mib) {
        return Err(Error::busy("insufficient host memory for peer networking"));
    }
    Ok(())
}

pub(crate) fn configure(root: &Path, config: &Config) -> Result<()> {
    let config = normalize_profile(config)?;
    let directory = root.join("peer");
    let retained = configured(root)?;
    let identity = if retained || present(&directory.join("identity.json"))? {
        Identity::load(&directory)?
    } else {
        Identity::generate()
    };
    if config.peers.iter().any(|p| p.id == identity.peer_id()) {
        return Err(Error::invalid(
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
            return Err(Error::invalid(
                "controller peer key differs from its retained trust record",
            ));
        }

        let mut resolved = config.clone();
        normalize_peer_profile(
            &mut resolved,
            &cluster,
            identity.peer_id(),
            PeerTraffic::Control,
        )?;
    } else if config
        .management
        .as_ref()
        .is_none_or(|m| m.domain != "auto")
    {
        return Err(Error::invalid(
            "new controller peer profiles require the auto cluster domain",
        ));
    }

    if retained {
        let retained: Config = private_read(&directory.join("config.json"))?;
        if serde_json::to_vec(&retained)? != serde_json::to_vec(&config)? {
            return Err(Error::internal(
                "retained Cell peer profile differs; restart with its original profile",
            ));
        }
        return Ok(());
    }

    if present(&root.join("cluster/identity.json"))?
        || present(&root.join("cluster/bootstrap.json"))?
        || present(&root.membership())?
    {
        return Err(Error::internal(
            "select libp2p before cluster bootstrap or node enrollment",
        ));
    }

    require_memory(config.memory_reservation()?)?;
    if !present(&directory.join("identity.json"))? {
        identity.persist_new(&directory)?;
    }
    Ok(host::atomic_json(&directory.join("config.json"), &config)?)
}

pub(crate) fn memory_reservation(root: &Path) -> Result<Option<cell_p2p::MemoryReservation>> {
    if !configured(root)? {
        return Ok(None);
    }

    let config: Config = private_read(&root.join("peer/config.json"))?;
    Ok(Some(config.memory_reservation()?))
}

// The fields of a local runtime inspection that enrollment checks rely on.
#[derive(Deserialize)]
pub(crate) struct RuntimeStatus {
    peer: PeerId,
    management: Option<RuntimeManagement>,
    stopped: bool,
}

#[derive(Deserialize)]
struct RuntimeManagement {
    domain: String,
}

#[derive(Deserialize)]
struct RuntimeInspection {
    status: RuntimeStatus,
}

impl RuntimeStatus {
    pub(crate) fn read(value: &serde_json::Value) -> Option<Self> {
        RuntimeInspection::deserialize(value)
            .ok()
            .map(|inspection| inspection.status)
    }

    pub(crate) fn belongs_to(&self, peer: PeerId, cluster: ClusterId) -> bool {
        self.peer == peer
            && self
                .management
                .as_ref()
                .is_some_and(|management| management.domain == cluster.to_string())
    }
}

pub(crate) struct Network {
    data_streams: Option<usize>,
    runtime: Option<Runtime>,
    pub incoming: mpsc::Receiver<Incoming>,
    api: JoinSet<Result<()>>,
    stop: CancellationToken,
}

impl Network {
    pub fn reject_incoming(&mut self) {
        let (_, receiver) = mpsc::channel(1);
        let mut incoming = mem::replace(&mut self.incoming, receiver);
        let stop = self.stop.clone();
        self.api.spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    stream = incoming.recv() => {
                        if stream.is_none() {
                            return Ok(());
                        }
                    }
                }
            }
        });
    }

    pub fn require_data(&self) -> Result<usize> {
        self.data_streams
            .ok_or_else(|| Error::invalid(DATA_UNAVAILABLE))
    }

    pub fn peer_id(&self) -> Result<PeerId> {
        Ok(self
            .runtime
            .as_ref()
            .ok_or_else(|| Error::internal("peer runtime is missing"))?
            .handle()
            .status()
            .peer)
    }

    pub async fn client(root: &Path, cluster: &Info) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let directory = local_directory(root);
        let identity = Identity::load(&directory)?;
        let connection = host::with_deadline(
            LOCAL_TIMEOUT,
            "local peer runtime connection",
            cell_p2p::connect_control(&directory, &cell_p2p::LocalRequest::Inspect),
        )
        .await?;
        match connection {
            Ok(mut stream) => {
                let reply: cell_p2p::LocalReply = host::with_deadline(
                    LOCAL_TIMEOUT,
                    "local peer runtime inspection",
                    cell_p2p::receive_local(&mut stream),
                )
                .await??;
                let cell_p2p::LocalReply::Ok { value } = reply else {
                    return Err(Error::internal("local peer runtime rejected inspection"));
                };
                if !RuntimeStatus::read(&value).is_some_and(|status| {
                    status.belongs_to(identity.peer_id(), cluster.id) && !status.stopped
                }) {
                    return Err(Error::internal(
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
                Self::start(root, cluster, PeerTraffic::Control)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub async fn finish<T>(network: Option<Self>, result: Result<T>) -> Result<T> {
        let cleanup = match network {
            Some(network) => network.shutdown().await,
            None => Ok(()),
        };
        match result {
            Ok(value) => cleanup.map(|()| value),
            Err(error) => {
                if cleanup.is_err() {
                    diagnostic::error!("peer runtime cleanup also failed");
                }
                Err(error)
            }
        }
    }

    pub fn start(root: &Path, cluster: &Info, traffic: PeerTraffic) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let directory = root.join("peer");
        let mut config: Config = private_read(&directory.join("config.json"))?;
        let identity = Identity::load(&directory)?;
        super::peers::check_activation(root, cluster.id, identity.peer_id())?;
        let data_streams =
            normalize_peer_profile(&mut config, cluster, identity.peer_id(), traffic)?;
        let memory = config.memory_reservation()?;
        let available = admission::host_memory()?.available_mib;
        if !Reservations::default().fits_memory(available, memory.memory_mib) {
            return Err(Error::busy("insufficient host memory for peer networking"));
        }

        protection::publish(root, [], None)?;
        let mut runtime = Runtime::start(identity, config, None)?;
        let handle = runtime.handle();
        let incoming = runtime.take_incoming()?;
        let server = LocalServer::bind(handle.clone(), &directory)?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let mut api = JoinSet::new();
        api.spawn(async move {
            let result = server.run(cancelled).await;
            handle.cancel();
            Ok(result?)
        });
        Ok(Some(Self {
            data_streams,
            runtime: Some(runtime),
            incoming,
            api,
            stop,
        }))
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.stop.cancel();
        let mut result = Ok(());
        while let Some(joined) = self.api.join_next().await {
            if let Err(error) = joined.map_err(Error::from).flatten() {
                result = Err(error);
            }
        }

        if let Some(runtime) = self.runtime.take() {
            let stopped = runtime.shutdown().await;
            result = result.and(Ok(stopped?));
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

pub(crate) async fn incoming(network: &mut Option<Network>) -> Option<Incoming> {
    match network {
        Some(network) => network.incoming.recv().await,
        None => future::pending().await,
    }
}

pub(crate) fn normalize_peer_profile(
    config: &mut Config,
    cluster: &Info,
    peer: PeerId,
    traffic: PeerTraffic,
) -> Result<Option<usize>> {
    let controller = cluster
        .libp2p
        .ok_or_else(|| Error::internal("cluster does not select peer management"))?;
    *config = normalize_profile(config)?;
    if config.peers.iter().any(|entry| entry.id == peer) {
        return Err(Error::invalid(
            "local peer identity is listed as a remote peer",
        ));
    }

    let domain = cluster.id.to_string();
    let management = config
        .management
        .as_mut()
        .ok_or_else(|| Error::internal("cell peer profile has no management domain"))?;
    if management.domain != "auto" && management.domain != domain {
        return Err(Error::internal(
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
        return Err(Error::internal(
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
    if traffic == PeerTraffic::Data && data_streams.is_none() {
        return Err(Error::invalid(DATA_UNAVAILABLE));
    }
    Ok(data_streams)
}

pub(crate) fn local_directory(root: &Path) -> PathBuf {
    root.join("peer")
}

#[cfg(test)]
mod tests;
