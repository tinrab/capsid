use std::{
    collections::BTreeSet,
    fs::{self, File},
    io,
    net::Ipv4Addr,
    os::unix::{fs::MetadataExt, net::UnixListener},
    time::Duration,
};

use capsid_attempt::{network::NetworkOptions, private_network};
use capsid_core::IgnoreNotFound;
use capsid_egress::gateway;
use capsid_error::{Error, Result};
use capsid_host::{AttemptDir, ProcessOnBoot, StateRoot};
use capsid_identity::private_read;
use capsid_model::{AttemptId, ProcessIdentity, RuntimeMode, versions};
use capsid_protocol::{boot::Network, network};
use nix::sched::{CloneFlags, setns, unshare};
use rustix::process::{getegid, geteuid};
use serde::{Deserialize, Serialize};

use crate::{
    FaultPoint, cleanup,
    command::{self, Namespace, THREAD_NAMESPACE},
    daemons::{self, Daemon, Kind},
    pasta,
    policy::{self, TABLE_PREFIX},
    preflight, protection,
    slots::{self, SLOTS},
    uplink,
};

const PROXY_STOP_TIMEOUT: Duration = Duration::from_secs(5);
const GUEST_LINK: &str = "guest0";

// The container end of a veth, which waits in the attempt namespace until the
// container's namespace exists.
const CONTAINER_PEER: &str = "guest1";

const CONTAINER_INTERFACE: &str = "eth0";

// The guest's side of the namespace: a tap that a VMM owns, or a veth whose
// other end goes into a container's namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestLink {
    Tap { owner: u32 },

    Veth,
}

// How the namespace reaches the node. A public uplink NATs guest traffic,
// optionally with a broker authority for credentialed routes; a restricted one
// carries only the proxy's own upstream connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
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

    pub fn is_present(&self) -> bool {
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
    pub mode: RuntimeMode,

    pub options: NetworkOptions,

    pub mib_per_second: u32,

    pub uplink: Uplink,

    pub private: Option<private_network::Context>,

    pub link: GuestLink,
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

    pub(crate) parent_namespace: u64,

    pub(crate) supervisor: ProcessOnBoot,

    // The /30 of the veth to the node; a confined lease has none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) slot: Option<u16>,

    pub options: NetworkOptions,

    pub(crate) mib_per_second: u32,

    pub uplink: Uplink,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_context: Option<private_network::Context>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub node_addresses: Vec<Ipv4Addr>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) dns: Option<ProcessIdentity>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) gateway: Option<ProcessIdentity>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) proxy: Option<ProcessIdentity>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) uplink_helper: Option<ProcessIdentity>,
}

impl LeaseRecord {
    // The lease of an attempt, if it has a network of its own.
    pub(crate) fn load(root: &StateRoot, attempt: AttemptId) -> Result<Option<Self>> {
        let path = root.attempt(attempt).network();
        let Some(lease) = private_read::<Self>(&path).ignore_not_found()? else {
            return Ok(None);
        };
        if lease.schema_version != versions::STATE_RECORD
            || lease.attempt != attempt
            || lease.slot.is_some_and(|slot| slot >= SLOTS)
        {
            return Err(Error::corrupt(
                "the network lease has another version, attempt, or address slot",
            ));
        }
        Ok(Some(lease))
    }

    // The lease that a helper process works for. The helper ends with the
    // supervisor that spawned it, which must still own the lease.
    pub(crate) fn of_helper(root: &StateRoot, attempt: AttemptId) -> Result<Self> {
        let lease = Self::load(root, attempt)?
            .ok_or_else(|| Error::not_found("network lease is missing"))?;
        if lease.supervisor.boot != capsid_host::boot_id()?
            || !capsid_host::bind_to_owner(&lease.supervisor.process)?
        {
            return Err(Error::denied("network helper supervisor ownership changed"));
        }
        Ok(lease)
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
        format!("capsid:{}:{}", self.supervisor.boot, self.attempt)
    }

    // Whether the lease has a veth and a table in the node's namespace.
    pub(crate) fn node_side(&self) -> bool {
        self.uplink.is_present() && self.slot.is_some()
    }

    fn slot(&self) -> Result<u16> {
        self.slot
            .ok_or_else(|| Error::internal("a confined network lease has no address slot"))
    }

    pub(crate) fn node_ip(&self) -> Result<Ipv4Addr> {
        Ok(slots::address(self.slot()?, 1))
    }

    pub(crate) fn peer_ip(&self) -> Result<Ipv4Addr> {
        Ok(slots::address(self.slot()?, 2))
    }

    pub fn proxied(&self) -> bool {
        self.uplink.authority().is_some()
    }

    fn set_daemon(&mut self, kind: Kind, identity: ProcessIdentity) {
        let slot = match kind {
            Kind::Dns => &mut self.dns,
            Kind::Gateway => &mut self.gateway,
            Kind::Proxy => &mut self.proxy,
            Kind::Uplink => &mut self.uplink_helper,
        };
        *slot = Some(identity);
    }

    // In stopping order, the reverse of startup.
    pub(crate) fn daemons(&self) -> impl Iterator<Item = (Kind, &ProcessIdentity)> {
        [
            (Kind::Proxy, &self.proxy),
            (Kind::Gateway, &self.gateway),
            (Kind::Dns, &self.dns),
            (Kind::Uplink, &self.uplink_helper),
        ]
        .into_iter()
        .filter_map(|(kind, identity)| Some((kind, identity.as_ref()?)))
    }
}

pub struct NetworkLease {
    root: StateRoot,

    directory: AttemptDir,

    record: LeaseRecord,

    parent: File,

    link: GuestLink,

    _reservation: Option<UnixListener>,

    daemons: Vec<Daemon>,

    before_runtime: bool,

    closed: bool,
}

impl NetworkLease {
    pub fn start(root: &StateRoot, attempt: AttemptId, plan: NetworkPlan) -> Result<Self> {
        plan.verify(attempt)?;
        plan.options.validate()?;
        protection::check_upstream(root, &plan.options)?;
        preflight::require(preflight::Mode::of(&plan.uplink), plan.mode)?;
        if fs::read_dir("/proc/self/task")?.count() != 1 {
            return Err(Error::internal(
                "network creation requires the single-threaded VM supervisor",
            ));
        }

        command::tool("dnsmasq", &["--version"])?;
        let parent = File::open(THREAD_NAMESPACE)?;
        let confined = plan.mode == RuntimeMode::Confined;
        // A confined attempt leaves the node's namespace alone, so it takes no
        // address slot there, and its own table holds the node addresses it
        // must not reach, read before it leaves the node's namespace.
        let slot = (!confined)
            .then(|| slots::reserve(attempt, plan.uplink.is_present()))
            .transpose()?;
        let protected = if confined && plan.uplink.is_present() {
            let mut protected =
                uplink::protected_addresses(Namespace::Current, &plan.options.protected_addresses)?;
            protected.extend(protection::read_optional(root)?);
            protected
        } else {
            BTreeSet::new()
        };
        let record = LeaseRecord {
            schema_version: versions::STATE_RECORD,
            attempt,
            parent_namespace: parent.metadata()?.ino(),
            supervisor: ProcessOnBoot::current()?,
            slot: slot.as_ref().map(|slot| slot.number),
            options: plan.options,
            mib_per_second: plan.mib_per_second,
            uplink: plan.uplink,
            private_context: plan.private,
            node_addresses: protected.iter().copied().collect(),
            dns: None,
            gateway: None,
            proxy: None,
            uplink_helper: None,
        };
        let directory = root.attempt(attempt);
        record.write(&directory)?;
        let mut network = Self {
            root: root.clone(),
            directory,
            record,
            parent,
            link: plan.link,
            _reservation: slot.map(|slot| slot.reservation),
            daemons: Vec::new(),
            before_runtime: true,
            closed: false,
        };
        network.fault_point().reach("network_reserved")?;
        if confined {
            // The uplink has to start in the node's namespaces, which the
            // supervisor is about to leave for good.
            if network.record.uplink.is_present() {
                network.spawn_daemon(Kind::Uplink)?;
            }

            enter_confined_namespaces()?;
        } else {
            unshare(CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
        }

        network.fault_point().reach("network_namespace")?;
        network.configure(protected)?;
        if network.record.node_side() {
            protection::refresh(
                &network.root,
                &network.record,
                Namespace::Node(&network.parent),
            )?;
        }
        Ok(network)
    }

    fn fault_point(&self) -> FaultPoint<'_> {
        FaultPoint {
            root: &self.root,
            attempt: self.record.attempt,
        }
    }

    fn configure(&mut self, protected: BTreeSet<Ipv4Addr>) -> Result<()> {
        let protected = if self.record.node_side() {
            let fault_point = FaultPoint {
                root: &self.root,
                attempt: self.record.attempt,
            };
            uplink::attach(&mut self.record, &self.directory, &self.parent, fault_point)?
        } else {
            if let Some(uplink) = self
                .daemons
                .iter_mut()
                .find(|daemon| daemon.kind() == Kind::Uplink)
            {
                uplink.release()?;
                self.wait_ready(Kind::Uplink, "network_uplink_ready")?;
            }
            protected
        };
        create_link(self.link)?;
        let policy = policy::Instance {
            public: self.record.uplink.public(),
            proxy: self.record.uplink.authority().is_some(),
            services: self.record.private_context.is_some(),
            protected: &protected,
            mib_per_second: self.record.mib_per_second,
        }
        .render()?;
        command::nft(Namespace::Current, &policy)?;
        self.fault_point().reach("network_instance_policy")?;
        command::ip(Namespace::Current, &["link", "set", GUEST_LINK, "up"])?;
        self.start_daemon(Kind::Dns, "network_dns_ready")?;
        if self.record.private_context.is_some() {
            self.start_daemon(Kind::Gateway, "network_gateway_ready")?;
        }

        if self.record.proxied() {
            self.start_daemon(Kind::Proxy, "network_proxy_ready")?;
        }
        Ok(())
    }

    fn spawn_daemon(&mut self, kind: Kind) -> Result<()> {
        let daemon = Daemon::spawn(&self.root, &self.directory, self.record.attempt, kind)?;
        self.record.set_daemon(kind, daemon.identity.clone());
        self.daemons.push(daemon);
        self.record.write(&self.directory)
    }

    fn start_daemon(&mut self, kind: Kind, ready: &str) -> Result<()> {
        self.spawn_daemon(kind)?;
        self.wait_ready(kind, ready)
    }

    fn wait_ready(&mut self, kind: Kind, ready: &str) -> Result<()> {
        let started =
            capsid_core::poll_until(kind.startup_timeout(), daemons::POLL_INTERVAL, || {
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
        let ready = match kind.address() {
            Some(address) => daemons::listening(address)?,
            None => pasta::ready()?,
        };
        if ready {
            return Ok(Some(()));
        }

        self.check()?;
        Ok(None)
    }

    // Moves the veth's container end into the namespace of `pid`, a container
    // that holds the namespace for the attempt's container, and configures it as
    // `guest/init` configures a VM's interface. The container has no
    // `NET_ADMIN`, so its interface is set up from here before it starts.
    pub fn attach_container(&mut self, pid: u32, network: Network) -> Result<()> {
        if self.link != GuestLink::Veth {
            return Err(Error::internal("only a veth attaches to a container"));
        }

        let route = match network {
            Network::Egress => "default",
            Network::Private => network::PRIVATE_SERVICES,
            Network::Isolated => {
                return Err(Error::internal("an isolated container has no interface"));
            }
        };
        let namespace = File::open(format!("/proc/{pid}/ns/net"))?;
        let path = command::descriptor_path(&namespace);
        command::ip(
            Namespace::Current,
            &["link", "set", CONTAINER_PEER, "netns", &path],
        )?;
        let container = Namespace::Container(&namespace);
        let interface = CONTAINER_INTERFACE;
        for args in [
            &["link", "set", "lo", "up"][..],
            &["link", "set", CONTAINER_PEER, "name", interface],
            &["link", "set", interface, "address", network::GUEST_MAC],
            &["addr", "add", network::GUEST_CIDR, "dev", interface],
            &["link", "set", interface, "up"],
            &[
                "route",
                "add",
                route,
                "via",
                network::HOST_ADDRESS,
                "dev",
                interface,
            ],
            &[
                "neigh",
                "replace",
                network::HOST_ADDRESS,
                "lladdr",
                network::HOST_MAC,
                "nud",
                "permanent",
                "dev",
                interface,
            ],
        ] {
            command::ip(container, args)?;
        }
        self.fault_point().reach("network_container_attached")
    }

    pub fn runtime_started(&mut self) {
        self.before_runtime = false;
    }

    // Takes the instance off its uplink for good.
    pub fn isolate(&self) -> Result<()> {
        if self.record.uplink.is_present() {
            uplink::detach()?;
        }
        Ok(())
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
                Kind::Dns | Kind::Gateway | Kind::Uplink => daemon.stop()?,
            }
        }

        self.fault_point().reach("network_dns_stopped")?;
        // A confined supervisor can't go back to the node's namespace, and has
        // nothing there to release.
        if self.record.slot.is_some() {
            // Keep namespace teardown from deleting the veth between the
            // node-side ownership lookup and explicit deletion after setns.
            let _private_namespace = File::open(THREAD_NAMESPACE)?;
            setns(&self.parent, CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
            cleanup::release(&self.record, Some(self.fault_point()))?;
        }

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

fn create_link(link: GuestLink) -> Result<()> {
    let current = Namespace::Current;
    match link {
        GuestLink::Tap { owner } => command::ip(
            current,
            &[
                "tuntap",
                "add",
                "dev",
                GUEST_LINK,
                "mode",
                "tap",
                "user",
                &owner.to_string(),
            ],
        )?,
        GuestLink::Veth => command::ip(
            current,
            &[
                "link",
                "add",
                GUEST_LINK,
                "type",
                "veth",
                "peer",
                "name",
                CONTAINER_PEER,
            ],
        )?,
    }

    command::ip(current, &["link", "set", "lo", "up"])?;
    command::ip(
        current,
        &["link", "set", GUEST_LINK, "address", network::HOST_MAC],
    )?;
    command::ip(
        current,
        &["addr", "add", network::HOST_CIDR, "dev", GUEST_LINK],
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
            GUEST_LINK,
        ],
    )?;
    command::tool("sysctl", &["-q", "-w", "net.ipv4.ip_forward=1"])
}

// Makes the attempt's user namespace, with the supervisor's user as root, and
// its network namespace inside it, so the supervisor and the tools it runs
// hold CAP_NET_ADMIN there.
fn enter_confined_namespaces() -> Result<()> {
    let (uid, gid) = (geteuid(), getegid());
    unshare(CloneFlags::CLONE_NEWUSER | CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
    // An unprivileged process may map only itself, and only after it gives up
    // `setgroups` in the namespace.
    fs::write("/proc/self/setgroups", "deny")?;
    fs::write("/proc/self/uid_map", format!("0 {} 1", uid.as_raw()))?;
    fs::write("/proc/self/gid_map", format!("0 {} 1", gid.as_raw()))?;
    Ok(())
}
