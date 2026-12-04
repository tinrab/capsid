mod authority;
mod worker;

use std::{
    collections::BTreeSet,
    future, io, mem,
    path::{Path, PathBuf},
    time::Duration,
};

pub(crate) use authority::{Origin, with_authority};
use capsid_client::Attachment;
use capsid_host::{StateLayout, diagnostic};
use capsid_identity::{Info, private_read};
use capsid_model::{ClusterId, versions};
use capsid_p2p::{Config, Identity, Incoming, LocalServer, Management, PeerId, Runtime};
use capsid_store::{
    node::{Ingress, NodeAddress},
    reservation::Reservations,
};
use tokio::{net::TcpStream, sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;
pub(crate) use worker::PeerIngress;

use super::{
    peers::{BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL},
    present,
};
use capsid_error::{Error, Result};
use capsid_network::protection;
use crate::worker::admission;

pub(crate) fn configured(root: &Path) -> Result<bool> {
    present(&root.peer_config())
}

pub(crate) async fn connect(directory: &Path, peer: PeerId, protocol: &str) -> Result<Attachment> {
    let request = capsid_p2p::LocalRequest::Open {
        peer,
        protocol: protocol.into(),
    };
    let mut stream = if protocol == CONTROL_PROTOCOL {
        capsid_p2p::connect_control(directory, &request).await
    } else {
        capsid_p2p::connect_local(directory, &request).await
    }?;
    match capsid_p2p::receive_local(&mut stream).await? {
        capsid_p2p::LocalReply::Opened => Ok(Box::new(capsid_p2p::Tunnel::new(stream))),
        capsid_p2p::LocalReply::Error { message, .. } => Err(Error::internal(format!(
            "selected libp2p transport: {message}"
        ))),
        _ => Err(Error::internal(
            "selected libp2p transport answered an open with another reply",
        )),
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

pub(crate) fn normalize_peer_profile(config: &Config) -> Result<Config> {
    let mut config = config.clone();
    if config.limits.management_reserved < 2
        || config.limits.management_streams <= config.limits.management_reserved
    {
        return Err(Error::invalid(
            "capsid peer profiles must reserve control capacity and a separate bulk stream permit",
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
                "capsid peer profiles derive management protocols; omit the management section",
            ));
        }
    };
    config.validate()?;
    if serde_json::to_vec(&config)?.len() > 64 * 1024 {
        return Err(Error::invalid(
            "capsid peer profile exceeds its persistent size limit",
        ));
    }
    Ok(config)
}

pub(crate) struct PreparedProfile {
    pub(crate) config: Config,
    pub(crate) memory: capsid_p2p::MemoryReservation,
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
    let config = normalize_peer_profile(config)?;
    let mut resolved = config.clone();
    resolve_peer_profile(&mut resolved, cluster, peer, traffic)?;
    let memory = resolved.memory_reservation()?;
    require_memory(memory)?;
    Ok(PreparedProfile { config, memory })
}

pub(crate) fn install_prepared(
    root: &Path,
    identity: &Identity,
    profile: &PreparedProfile,
) -> Result<()> {
    let directory = root.peer_directory();
    if !present(&directory.join("identity.json"))? {
        identity.persist_new(&directory)?;
    }
    Ok(capsid_host::atomic_json(
        &directory.join("config.json"),
        &profile.config,
    )?)
}

fn require_memory(memory: capsid_p2p::MemoryReservation) -> Result<()> {
    let available = capsid_host::host_memory()?.available_mib;
    if !Reservations::default().fits_memory(available, memory.memory_mib) {
        return Err(Error::busy("insufficient host memory for peer networking"));
    }
    Ok(())
}

pub(crate) fn install_peer_profile(root: &Path, config: &Config) -> Result<()> {
    let config = normalize_peer_profile(config)?;
    let directory = root.peer_directory();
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

    let trust = [root.cluster_identity(), root.cluster_bootstrap()]
        .into_iter()
        .find_map(|path| match present(&path) {
            Ok(true) => Some(
                private_read::<capsid_identity::Identity>(&path)
                    .map(|v| v.info)
                    .map_err(Error::from),
            ),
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
        resolve_peer_profile(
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
                "retained Capsid peer profile differs; restart with its original profile",
            ));
        }
        return Ok(());
    }

    if present(&root.cluster_identity())?
        || present(&root.cluster_bootstrap())?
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
    Ok(capsid_host::atomic_json(
        &directory.join("config.json"),
        &config,
    )?)
}

pub(crate) fn peer_memory_reservation(
    root: &Path,
) -> Result<Option<capsid_p2p::MemoryReservation>> {
    if !configured(root)? {
        return Ok(None);
    }

    let config: Config = private_read(&root.peer_config())?;
    Ok(Some(config.memory_reservation()?))
}

pub(crate) fn runtime_belongs_to(
    status: &capsid_p2p::Status,
    peer: PeerId,
    cluster: ClusterId,
) -> bool {
    status.peer == peer
        && status
            .management
            .as_ref()
            .is_some_and(|management| management.domain == cluster.to_string())
}

pub(crate) struct Network {
    data_streams: Option<usize>,
    runtime: Option<Runtime>,
    pub(crate) incoming: mpsc::Receiver<Incoming>,
    api: JoinSet<Result<()>>,
    stop: CancellationToken,
}

impl Network {
    pub(crate) fn reject_incoming(&mut self) {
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

    pub(crate) fn require_data(&self) -> Result<usize> {
        self.data_streams
            .ok_or_else(|| Error::invalid(DATA_UNAVAILABLE))
    }

    pub(crate) fn peer_id(&self) -> Result<PeerId> {
        Ok(self
            .runtime
            .as_ref()
            .ok_or_else(|| Error::internal("peer runtime is missing"))?
            .handle()
            .status()
            .peer)
    }

    pub(crate) async fn client(root: &Path, cluster: &Info) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let directory = local_directory(root);
        let identity = Identity::load(&directory)?;
        let connection = capsid_host::with_deadline(
            LOCAL_TIMEOUT,
            "local peer runtime connection",
            capsid_p2p::connect_control(&directory, &capsid_p2p::LocalRequest::Inspect),
        )
        .await?;
        match connection {
            Ok(mut stream) => {
                let reply: capsid_p2p::LocalReply = capsid_host::with_deadline(
                    LOCAL_TIMEOUT,
                    "local peer runtime inspection",
                    capsid_p2p::receive_local(&mut stream),
                )
                .await??;
                let capsid_p2p::LocalReply::Inspected(inspection) = reply else {
                    return Err(Error::internal("local peer runtime rejected inspection"));
                };
                if !runtime_belongs_to(&inspection.status, identity.peer_id(), cluster.id)
                    || inspection.status.stopped
                {
                    return Err(Error::internal(
                        "local peer runtime differs from this node's enrolled transport",
                    ));
                }
                Ok(None)
            }
            Err(capsid_p2p::Error::Io(error))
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

    pub(crate) async fn finish<T>(network: Option<Self>, result: Result<T>) -> Result<T> {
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

    pub(crate) fn start(root: &Path, cluster: &Info, traffic: PeerTraffic) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let directory = root.peer_directory();
        let mut config: Config = private_read(&directory.join("config.json"))?;
        let identity = Identity::load(&directory)?;
        super::peers::check_activation(root, cluster.id, identity.peer_id())?;
        let data_streams = resolve_peer_profile(&mut config, cluster, identity.peer_id(), traffic)?;
        let memory = config.memory_reservation()?;
        let available = capsid_host::host_memory()?.available_mib;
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

    pub(crate) async fn shutdown(mut self) -> Result<()> {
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

pub(crate) fn resolve_peer_profile(
    config: &mut Config,
    cluster: &Info,
    peer: PeerId,
    traffic: PeerTraffic,
) -> Result<Option<usize>> {
    let controller = cluster
        .libp2p
        .ok_or_else(|| Error::internal("cluster does not select peer management"))?;
    *config = normalize_peer_profile(config)?;
    if config.peers.iter().any(|entry| entry.id == peer) {
        return Err(Error::invalid(
            "local peer identity is listed as a remote peer",
        ));
    }

    let domain = cluster.id.to_string();
    let management = config
        .management
        .as_mut()
        .ok_or_else(|| Error::internal("capsid peer profile has no management domain"))?;
    if management.domain != "auto" && management.domain != domain {
        return Err(Error::internal(
            "capsid peer profile belongs to a different cluster",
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
            "capsid peer profile does not authorize its enrolled controller",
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
    root.peer_directory()
}

#[cfg(test)]
mod tests;
