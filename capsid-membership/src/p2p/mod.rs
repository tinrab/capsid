mod authority;

use std::{collections::BTreeSet, future, io, mem, time::Duration};

pub use authority::{Origin, with_authority};
use capsid_client::Attachment;
use capsid_cluster_protocol::{
    BULK_PROTOCOL, CONTROL_PROTOCOL, DATA_PROTOCOL, WorkerProtocol, connect_destination,
};
use capsid_core::{ErrorReport, diagnostic, len_u64, procfs, units::KIB};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, present};
use capsid_identity::{Credentials, Identity as ClusterIdentity, Info, private_read};
use capsid_model::{ClusterId, NodeId, versions};
use capsid_network::protection;
use capsid_p2p::{
    Config, Identity, Incoming, Inspection, LocalReply, LocalRequest, LocalServer, Management,
    MemoryReservation, PeerId, Runtime, Status,
};
use capsid_placement::{node::Ingress, reservation::Reservations};
use tokio::{net::UnixStream, sync::mpsc, task::JoinSet};
use tokio_util::sync::CancellationToken;

use crate::peers::check_activation;

// A new controller's profile names this domain until its cluster exists.
const AUTO_DOMAIN: &str = "auto";

const MAX_PROFILE_BYTES: u64 = 64 * KIB;

const INSPECT_TIMEOUT: Duration = Duration::from_secs(3);

const DATA_UNAVAILABLE: &str = "peer ingress requires its data protocol, controller permission, and at least three management stream permits";

pub fn configured(root: &StateRoot) -> Result<bool> {
    Ok(present(&root.peer().config())?)
}

// The cluster a controller's peer runtime belongs to, once it is open to
// other hosts.
pub(crate) fn controller_trust(root: &StateRoot) -> Result<Option<Info>> {
    Ok(ClusterIdentity::load_if_present(root)?
        .filter(|identity| identity.endpoint.is_some())
        .map(|identity| identity.info))
}

pub async fn connect_data(root: &StateRoot, ingress: Ingress) -> Result<Attachment> {
    ingress.validate()?;
    if !ingress.available() || ingress.version() != versions::CLUSTER_PROTOCOL {
        return Err(Error::busy(
            "worker data route is unavailable or unsupported",
        ));
    }
    match ingress.destination() {
        Some(destination) => {
            connect_destination(Some(&root.peer()), destination, DATA_PROTOCOL).await
        }
        None => Ok(Box::new(UnixStream::connect(root.ingress_socket()).await?)),
    }
}

// Connects to worker `node` over its ingress, for `protocol`.
pub async fn connect_worker(
    root: &StateRoot,
    cluster: &Info,
    credentials: Credentials<'_>,
    (node, ingress): (NodeId, Ingress),
    protocol: WorkerProtocol,
) -> Result<Attachment> {
    let transport = connect_data(root, ingress).await?;
    let stream = capsid_cluster_protocol::connect_worker(
        cluster,
        Some(credentials),
        node,
        protocol,
        transport,
    )
    .await?;
    Ok(Box::new(stream))
}

pub fn normalize_peer_profile(config: &Config) -> Result<Config> {
    let mut config = config.clone();
    if config.limits.management_reserved < 2
        || config.limits.management_streams <= config.limits.management_reserved
    {
        return Err(Error::invalid(
            "capsid peer profiles must reserve control capacity and a separate bulk stream permit",
        ));
    }

    let derived = Management {
        domain: AUTO_DOMAIN.into(),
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
    if len_u64(serde_json::to_vec(&config)?.len()) > MAX_PROFILE_BYTES {
        return Err(Error::invalid(
            "capsid peer profile exceeds its persistent size limit",
        ));
    }
    Ok(config)
}

pub(crate) struct PreparedProfile {
    pub config: Config,

    pub memory: MemoryReservation,
}

// Whether a node's peer runtime must also carry data streams for its workloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerTraffic {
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
    root: &StateRoot,
    identity: &Identity,
    profile: &PreparedProfile,
) -> Result<()> {
    if !present(&root.peer().identity())? {
        identity.persist_new(&root.peer())?;
    }
    Ok(capsid_host::atomic_json(
        &root.peer().config(),
        &profile.config,
    )?)
}

fn require_memory(memory: MemoryReservation) -> Result<()> {
    let available = procfs::meminfo()?.available_mib;
    if !Reservations::default().fits_memory(available, memory.memory_mib) {
        return Err(Error::busy("insufficient host memory for peer networking"));
    }
    Ok(())
}

pub fn install_peer_profile(root: &StateRoot, config: &Config) -> Result<()> {
    let config = normalize_peer_profile(config)?;
    let directory = root.peer();
    let retained = configured(root)?;
    let identity = if retained || present(&root.peer().identity())? {
        Identity::load(&directory)?
    } else {
        Identity::generate()
    };
    if config.peers.iter().any(|p| p.id == identity.peer_id()) {
        return Err(Error::invalid(
            "local peer identity is listed as a remote peer",
        ));
    }

    if let Some(cluster) = controller_trust(root)? {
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
        .is_none_or(|m| m.domain != AUTO_DOMAIN)
    {
        return Err(Error::invalid(
            "new controller peer profiles require the auto cluster domain",
        ));
    }

    if retained {
        let retained: Config = private_read(&root.peer().config())?;
        if serde_json::to_vec(&retained)? != serde_json::to_vec(&config)? {
            return Err(Error::conflict(
                "retained Capsid peer profile differs; restart with its original profile",
            ));
        }
        return Ok(());
    }

    // A controller's host holds the membership of its own worker.
    if controller_trust(root)?.is_some()
        || present(&root.membership())? && !present(&root.cluster().identity())?
    {
        return Err(Error::conflict(
            "select libp2p before opening the cluster or enrolling the node",
        ));
    }

    require_memory(config.memory_reservation()?)?;
    if !present(&root.peer().identity())? {
        identity.persist_new(&directory)?;
    }
    Ok(capsid_host::atomic_json(&root.peer().config(), &config)?)
}

pub fn peer_memory_reservation(root: &StateRoot) -> Result<Option<MemoryReservation>> {
    if !configured(root)? {
        return Ok(None);
    }

    let config: Config = private_read(&root.peer().config())?;
    Ok(Some(config.memory_reservation()?))
}

// What the libp2p runtime of this host says of itself.
pub async fn inspect(root: &StateRoot) -> Result<Box<Inspection>> {
    let query = async {
        let mut stream = capsid_p2p::connect_control(&root.peer(), &LocalRequest::Inspect).await?;
        match capsid_p2p::receive_local(&mut stream).await? {
            LocalReply::Inspected(inspection) => Ok(inspection),
            _ => Err(Error::unexpected_reply("the local peer runtime")),
        }
    };
    capsid_host::with_deadline(INSPECT_TIMEOUT, "local peer runtime inspection", query).await?
}

pub fn runtime_belongs_to(status: &Status, peer: PeerId, cluster: ClusterId) -> bool {
    status.peer == peer
        && status
            .management
            .as_ref()
            .is_some_and(|management| management.domain == cluster.to_string())
}

pub struct Network {
    data_streams: Option<usize>,

    pub runtime: Option<Runtime>,

    pub incoming: mpsc::Receiver<Incoming>,

    pub api: JoinSet<Result<()>>,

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
                    () = stop.cancelled() => return Ok(()),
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

    pub async fn client(root: &StateRoot, cluster: &Info) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let identity = Identity::load(&root.peer())?;
        match inspect(root).await {
            Ok(inspection) => {
                if !runtime_belongs_to(&inspection.status, identity.peer_id(), cluster.id)
                    || inspection.status.stopped
                {
                    return Err(Error::conflict(
                        "local peer runtime differs from this node's enrolled transport",
                    ));
                }
                Ok(None)
            }
            Err(Error::Io(error))
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
            {
                Self::start(root, cluster, PeerTraffic::Control)
            }
            Err(error) => Err(error),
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
                if let Err(failed) = cleanup {
                    diagnostic::error!("peer runtime cleanup also failed: {}", failed.report());
                }
                Err(error)
            }
        }
    }

    pub fn start(root: &StateRoot, cluster: &Info, traffic: PeerTraffic) -> Result<Option<Self>> {
        if cluster.libp2p.is_none() {
            return Ok(None);
        }

        let directory = root.peer();
        let mut config: Config = private_read(&root.peer().config())?;
        let identity = Identity::load(&directory)?;
        check_activation(root, cluster.id, identity.peer_id())?;
        let data_streams = resolve_peer_profile(&mut config, cluster, identity.peer_id(), traffic)?;
        require_memory(config.memory_reservation()?)?;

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

pub async fn incoming(network: &mut Option<Network>) -> Option<Incoming> {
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
        .ok_or_else(|| Error::invalid("cluster does not select peer management"))?;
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
    if management.domain != AUTO_DOMAIN && management.domain != domain {
        return Err(Error::invalid(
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
        return Err(Error::invalid(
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
