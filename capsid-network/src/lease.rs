use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    net::Ipv4Addr,
    os::unix::{fs::MetadataExt, net::UnixListener},
    path::{Path, PathBuf},
    process,
    time::Duration,
};

use capsid_attempt::{network::NetworkOptions, private_network};
use capsid_egress::gateway;
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, IgnoreNotFound, StateLayout};
use capsid_identity::private_read;
use capsid_model::{AttemptId, ProcessIdentity, time::BootId, versions};
use capsid_protocol::network;
use nix::sched::{CloneFlags, setns, unshare};
use serde::{Deserialize, Serialize};

use crate::{
    FaultPoint, cleanup,
    command::{self, Namespace, THREAD_NAMESPACE},
    daemons::{self, Daemon, Kind},
    policy::{self, TABLE_PREFIX},
    preflight, protection,
    slots::{self, SLOTS},
    uplink,
};

const PROXY_STOP_TIMEOUT: Duration = Duration::from_secs(5);
const GUEST_TAP: &str = "guest0";

// How the namespace reaches the node. A public uplink NATs guest traffic,
// optionally with a broker authority for credentialed routes; a restricted one
// carries only the proxy's own upstream connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Uplink {
    None,

    Public { broker: Option<gateway::Context> },

    Restricted { authority: gateway::Context },
}

impl Uplink {
    pub fn new(public: bool, authority: Option<gateway::Context>) -> Self {
        match (public, authority) {
            (true, broker) => Self::Public { broker },
            (false, Some(authority)) => Self::Restricted { authority },
            (false, None) => Self::None,
        }
    }

    pub fn exists(&self) -> bool {
        !matches!(self, Self::None)
    }

    pub fn public(&self) -> bool {
        matches!(self, Self::Public { .. })
    }

    pub fn authority(&self) -> Option<&gateway::Context> {
        match self {
            Self::Public { broker } => broker.as_ref(),
            Self::Restricted { authority } => Some(authority),
            Self::None => None,
        }
    }
}

pub struct NetworkPlan {
    pub options: NetworkOptions,

    pub uplink: Uplink,

    pub private: Option<private_network::Context>,

    pub proxy_socket: Option<PathBuf>,
}

impl NetworkPlan {
    fn verify(&self, attempt: AttemptId) -> Result<()> {
        let private = self.private.as_ref();
        let mismatch = private.is_some_and(|private| private.attempt != attempt)
            || self.uplink.authority().is_some_and(|context| {
                context.handle.scope.attempt != attempt
                    || private
                        .is_some_and(|private| private.instance != context.handle.scope.instance)
            });
        if mismatch {
            return Err(Error::conflict("network namespace attempt mismatch"));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LeaseRecord {
    pub(crate) schema_version: u32,
    pub(crate) attempt: AttemptId,
    pub(crate) host_boot_id: BootId,
    pub(crate) parent_namespace: u64,
    pub(crate) supervisor: ProcessIdentity,
    pub(crate) slot: u16,
    pub options: NetworkOptions,
    pub uplink: Uplink,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<private_network::Context>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_socket: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_addresses: Vec<Ipv4Addr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dns: Option<ProcessIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) gateway: Option<ProcessIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) proxy: Option<ProcessIdentity>,
}

impl LeaseRecord {
    pub(crate) fn read(directory: &AttemptDir) -> Result<Option<Self>> {
        Ok(private_read(&directory.network()).ignore_not_found()?)
    }

    pub(crate) fn write(&self, directory: &AttemptDir) -> Result<()> {
        Ok(capsid_host::atomic_json(&directory.network(), self)?)
    }

    fn compact_attempt(&self) -> String {
        self.attempt.as_uuid().simple().to_string()
    }

    pub(crate) fn interface(&self) -> String {
        format!("ce{}", &self.compact_attempt()[..12])
    }

    pub(crate) fn table(&self) -> String {
        format!("{TABLE_PREFIX}{}", self.compact_attempt())
    }

    pub(crate) fn owner(&self) -> String {
        format!("capsid:{}:{}", self.host_boot_id, self.attempt)
    }

    pub(crate) fn node_ip(&self) -> Ipv4Addr {
        slots::address(self.slot, 1)
    }

    pub(crate) fn peer_ip(&self) -> Ipv4Addr {
        slots::address(self.slot, 2)
    }

    pub fn proxied(&self) -> bool {
        self.uplink.authority().is_some() || self.uplink.public() && self.proxy_socket.is_some()
    }

    pub(crate) fn valid(&self, attempt: AttemptId) -> bool {
        self.attempt == attempt
            && self.schema_version == versions::STATE_RECORD
            && self.slot < SLOTS
    }

    fn set_daemon(&mut self, kind: Kind, identity: ProcessIdentity) {
        let slot = match kind {
            Kind::Dns => &mut self.dns,
            Kind::Gateway => &mut self.gateway,
            Kind::Proxy => &mut self.proxy,
        };
        *slot = Some(identity);
    }

    // In stopping order, the reverse of startup.
    pub(crate) fn daemons(&self) -> impl Iterator<Item = (Kind, &ProcessIdentity)> {
        [
            (Kind::Proxy, &self.proxy),
            (Kind::Gateway, &self.gateway),
            (Kind::Dns, &self.dns),
        ]
        .into_iter()
        .filter_map(|(kind, identity)| Some((kind, identity.as_ref()?)))
    }
}

pub struct NetworkLease {
    root: PathBuf,
    directory: AttemptDir,
    record: LeaseRecord,
    parent: File,
    _reservation: UnixListener,
    daemons: Vec<Daemon>,
    before_runtime: bool,
    closed: bool,
}

impl NetworkLease {
    pub fn start(root: &Path, attempt: AttemptId, tap_uid: u32, plan: NetworkPlan) -> Result<Self> {
        plan.verify(attempt)?;
        plan.options.validate()?;
        protection::check_upstream(root, &plan.options)?;
        preflight::require(preflight::Mode::of(&plan.uplink))?;
        if fs::read_dir("/proc/self/task")?.count() != 1 {
            return Err(Error::internal(
                "network creation requires the single-threaded VM supervisor",
            ));
        }

        command::tool("dnsmasq", &["--version"])?;
        let parent = File::open(THREAD_NAMESPACE)?;
        let slot = slots::reserve(attempt, plan.uplink.exists())?;
        let record = LeaseRecord {
            schema_version: versions::STATE_RECORD,
            attempt,
            host_boot_id: capsid_host::boot_id()?,
            parent_namespace: parent.metadata()?.ino(),
            supervisor: capsid_host::process_identity(process::id())?,
            slot: slot.number,
            options: plan.options,
            uplink: plan.uplink,
            private_context: plan.private,
            proxy_socket: plan.proxy_socket,
            node_addresses: Vec::new(),
            dns: None,
            gateway: None,
            proxy: None,
        };
        let directory = root.attempt(attempt);
        record.write(&directory)?;
        let mut network = Self {
            root: root.to_path_buf(),
            directory,
            record,
            parent,
            _reservation: slot.reservation,
            daemons: Vec::new(),
            before_runtime: true,
            closed: false,
        };
        network.fault_point().reach("network_reserved")?;
        unshare(CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
        network.fault_point().reach("network_namespace")?;
        network.configure(tap_uid)?;
        protection::refresh(
            &network.root,
            &network.record,
            Namespace::Node(&network.parent),
        )?;
        Ok(network)
    }

    fn fault_point(&self) -> FaultPoint<'_> {
        FaultPoint {
            root: &self.root,
            attempt: self.record.attempt,
        }
    }

    fn configure(&mut self, tap_uid: u32) -> Result<()> {
        let protected = if self.record.uplink.exists() {
            let fault_point = FaultPoint {
                root: &self.root,
                attempt: self.record.attempt,
            };
            uplink::attach(&mut self.record, &self.directory, &self.parent, fault_point)?
        } else {
            BTreeSet::new()
        };
        create_tap(tap_uid)?;
        let policy = policy::Instance {
            public: self.record.uplink.public(),
            proxy: self.record.uplink.authority().is_some(),
            services: self.record.private_context.is_some(),
            protected: &protected,
        }
        .render()?;
        command::nft(Namespace::Current, &policy)?;
        self.fault_point().reach("network_instance_policy")?;
        command::ip(Namespace::Current, &["link", "set", GUEST_TAP, "up"])?;
        self.start_daemon(Kind::Dns, "network_dns_ready")?;
        if self.record.private_context.is_some() {
            self.start_daemon(Kind::Gateway, "network_gateway_ready")?;
        }

        if self.record.proxied() {
            self.start_daemon(Kind::Proxy, "network_proxy_ready")?;
        }
        Ok(())
    }

    fn start_daemon(&mut self, kind: Kind, ready: &str) -> Result<()> {
        let daemon = Daemon::spawn(&self.root, &self.directory, self.record.attempt, kind)?;
        self.record.set_daemon(kind, daemon.identity.clone());
        self.daemons.push(daemon);
        self.record.write(&self.directory)?;
        let started =
            capsid_host::poll_until(kind.startup_timeout(), daemons::POLL_INTERVAL, || {
                self.probe(kind)
            })?;
        if started.is_none() {
            return Err(Error::timed_out(format!(
                "{} startup timed out",
                kind.as_str()
            )));
        }
        self.fault_point().reach(ready)
    }

    fn probe(&mut self, kind: Kind) -> Result<Option<()>> {
        if daemons::listening(kind.address())? {
            return Ok(Some(()));
        }

        self.check()?;
        Ok(None)
    }

    pub fn runtime_started(&mut self) {
        self.before_runtime = false;
    }

    pub fn check(&mut self) -> Result<()> {
        self.daemons.iter_mut().rev().try_for_each(Daemon::check)
    }

    pub fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }

        while let Some(daemon) = self.daemons.pop() {
            match daemon.kind() {
                Kind::Proxy => self.stop_proxy(daemon)?,
                Kind::Dns | Kind::Gateway => daemon.stop()?,
            }
        }

        self.fault_point().reach("network_dns_stopped")?;
        // Keep namespace teardown from deleting the veth between the node-side
        // ownership lookup and explicit deletion after setns.
        let _private_namespace = File::open(THREAD_NAMESPACE)?;
        setns(&self.parent, CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
        cleanup::release(&self.record, Some(self.fault_point()))?;
        self.closed = true;
        Ok(())
    }

    // The proxy settles its open operations with the grant authority before it
    // exits, so it is asked to stop rather than killed.
    fn stop_proxy(&self, mut proxy: Daemon) -> Result<()> {
        capsid_host::atomic_json(&self.directory.proxy_stop(), &true)?;
        let Some(status) = proxy.wait_for_exit(PROXY_STOP_TIMEOUT)? else {
            return Err(Error::timed_out("restricted proxy cleanup timed out"));
        };
        if !status.success() {
            return Err(Error::internal(
                "restricted proxy cleanup remains uncertain",
            ));
        }
        proxy.stop()
    }
}

impl Drop for NetworkLease {
    fn drop(&mut self) {
        // A failed setup unwinds here. Once the runtime has started, the
        // supervisor closes the lease itself and reports the outcome; before
        // that, a close failure leaves the lease record for `cleanup`.
        if self.before_runtime {
            let _ = self.close();
        }
    }
}

fn create_tap(tap_uid: u32) -> Result<()> {
    let current = Namespace::Current;
    let uid = tap_uid.to_string();
    command::ip(
        current,
        &[
            "tuntap", "add", "dev", GUEST_TAP, "mode", "tap", "user", &uid,
        ],
    )?;
    command::ip(current, &["link", "set", "lo", "up"])?;
    command::ip(
        current,
        &["link", "set", GUEST_TAP, "address", network::HOST_MAC],
    )?;
    command::ip(
        current,
        &["addr", "add", network::HOST_CIDR, "dev", GUEST_TAP],
    )?;
    command::ip(
        current,
        &[
            "neigh",
            "replace",
            network::GUEST_ADDRESS,
            "lladdr",
            network::GUEST_MAC,
            "nud",
            "permanent",
            "dev",
            GUEST_TAP,
        ],
    )?;
    command::tool("sysctl", &["-q", "-w", "net.ipv4.ip_forward=1"])
}
