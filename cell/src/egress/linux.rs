use crate::{
    domain::{AttemptId, ProcessIdentity, RequestId},
    fault, host,
    logs::RetainedLog,
    private_network::Context,
    versions,
};
use std::{
    collections::BTreeSet,
    fs::{self, File},
    io::{self, Read, Seek, SeekFrom, Write},
    net::{Ipv4Addr, TcpStream},
    os::{
        fd::AsRawFd,
        linux::net::SocketAddrExt,
        unix::{
            fs::MetadataExt,
            net::{SocketAddr, UnixListener},
            process::CommandExt,
        },
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use ipnet::Ipv4Net;
use nix::sched::{CloneFlags, setns, unshare};
use serde::{Deserialize, Serialize};

use super::Budget;

pub(super) mod protection;

const BLOCKED: &str = include_str!("../../../network/blocked4.nft");
const INSTANCE_POLICY: &str = include_str!("../../../network/egress.nft");
const SLOTS: u16 = 16384;
const MAX_OUTPUT: u64 = 512 * 1024;

/// Check node networking prerequisites without changing global configuration.
pub fn preflight() -> io::Result<()> {
    preflight_mode(true)
}
/// Check private NIC prerequisites without requiring an internet uplink.
pub fn preflight_private() -> io::Result<()> {
    preflight_mode(false)
}
fn preflight_mode(public: bool) -> io::Result<()> {
    let status = fs::read_to_string("/proc/self/status")?;
    let caps = status
        .lines()
        .find_map(|line| line.strip_prefix("CapEff:\t"))
        .and_then(|value| u64::from_str_radix(value, 16).ok())
        .unwrap_or(0);
    let needed = (1 << 12) | (1 << 21);
    if caps & needed != needed {
        if !public {
            return Err(io::Error::other(
                "private networking requires CAP_NET_ADMIN and CAP_SYS_ADMIN on the compute node",
            ));
        }
        return Err(io::Error::other(
            "public egress requires CAP_NET_ADMIN and CAP_SYS_ADMIN on the compute node; use --egress none for isolated execution",
        ));
    }
    if public && fs::read_to_string("/proc/sys/net/ipv4/ip_forward")?.trim() != "1" {
        return Err(io::Error::other(
            "public egress requires node IPv4 forwarding to be enabled",
        ));
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    for name in [
        "ip",
        "nft",
        "conntrack",
        "nsenter",
        "unshare",
        "dnsmasq",
        "sysctl",
    ] {
        if !std::env::split_paths(&path).any(|directory| {
            fs::metadata(directory.join(name)).is_ok_and(|m| m.is_file() && m.mode() & 0o111 != 0)
        }) {
            return Err(io::Error::other(format!(
                "{} requires host tool {name}; enter nix develop or install the compute-node tools",
                if public {
                    "public egress"
                } else {
                    "private networking"
                }
            )));
        }
    }
    Ok(())
}

/// Node-selected resolver and additional protected public management addresses.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkOptions {
    /// One public IPv4 recursive DNS server, never ambient host resolver settings.
    pub dns_upstream: Ipv4Addr,
    /// Additional operator-protected endpoints, independent of ordinary image input.
    pub protected_addresses: Vec<Ipv4Addr>,
}

impl Default for NetworkOptions {
    fn default() -> Self {
        Self {
            dns_upstream: Ipv4Addr::new(1, 1, 1, 1),
            protected_addresses: Vec::new(),
        }
    }
}

impl NetworkOptions {
    /// Validate trusted daemon configuration before accepting work.
    pub fn validate(&self) -> io::Result<()> {
        if self.protected_addresses.len() > 256
            || self.protected_addresses.contains(&self.dns_upstream)
            || blocked_networks()?
                .iter()
                .any(|net| net.contains(&self.dns_upstream))
        {
            return Err(io::Error::other(
                "egress requires a public IPv4 DNS upstream and at most 256 protected addresses",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Lease {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restricted: Option<super::gateway::Context>,
    /// A container's channel socket where the egress proxy also listens.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proxy_socket: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    node_addresses: Vec<Ipv4Addr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    proxy: Option<ProcessIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    private_context: Option<Context>,
    #[serde(default = "default_public", skip_serializing_if = "is_public")]
    public_egress: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    gateway: Option<ProcessIdentity>,
    schema_version: u32,
    attempt: AttemptId,
    host_boot_id: String,
    parent_namespace: u64,
    supervisor: ProcessIdentity,
    slot: u16,
    dns: Option<ProcessIdentity>,
    options: NetworkOptions,
}

fn default_public() -> bool {
    true
}
fn is_public(value: &bool) -> bool {
    *value
}

impl Lease {
    fn interface(&self) -> String {
        format!("ce{}", &self.attempt.to_string().replace('-', "")[..12])
    }
    fn table(&self) -> String {
        format!("cell_{}", self.attempt.to_string().replace('-', ""))
    }
    fn owner(&self) -> String {
        format!("cell:{}:{}", self.host_boot_id, self.attempt)
    }
    fn node_ip(&self) -> Ipv4Addr {
        address(self.slot, 1)
    }
    fn peer_ip(&self) -> Ipv4Addr {
        address(self.slot, 2)
    }
    /// A restricted guest, or a container that reaches public destinations
    /// through the proxy because it has no network of its own.
    fn proxied(&self) -> bool {
        self.restricted.is_some() || (self.public_egress && self.proxy_socket.is_some())
    }
}

fn address(slot: u16, suffix: u8) -> Ipv4Addr {
    let offset = u32::from(slot) * 4 + u32::from(suffix);
    Ipv4Addr::from(u32::from(Ipv4Addr::new(100, 127, 0, 0)) + offset)
}

pub(super) fn blocked_networks() -> io::Result<Vec<Ipv4Net>> {
    let value = BLOCKED
        .split_once("= {")
        .and_then(|(_, s)| s.split_once('}'))
        .map(|(s, _)| s)
        .ok_or_else(|| io::Error::other("invalid embedded destination policy"))?;
    value
        .split(',')
        .map(|s| s.trim().parse().map_err(io::Error::other))
        .collect()
}

fn occupied_subnets() -> io::Result<Vec<Ipv4Net>> {
    let routes: serde_json::Value = serde_json::from_slice(&command(
        &[],
        &["ip", "-json", "route", "show", "table", "all"],
        None,
    )?)?;
    let mut occupied: Vec<Ipv4Net> = routes
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|row| {
            let destination = row.get("dst")?.as_str()?;
            destination.parse().ok().or_else(|| {
                destination
                    .parse::<Ipv4Addr>()
                    .ok()
                    .and_then(|ip| Ipv4Net::new(ip, 32).ok())
            })
        })
        .collect();
    // Node tables outlive a dead namespace and pin its source address until
    // collection removes NAT state. Prefer the exact lease set on new tables.
    let sets: serde_json::Value =
        serde_json::from_slice(&command(&[], &["nft", "-json", "list", "sets"], None)?)?;
    let sets: Vec<_> = sets
        .get("nftables")
        .and_then(|rows| rows.as_array())
        .into_iter()
        .flatten()
        .filter_map(|row| row.get("set"))
        .filter(|set| {
            set.get("family").and_then(|v| v.as_str()) == Some("inet")
                && set
                    .get("table")
                    .and_then(|v| v.as_str())
                    .is_some_and(|name| name.starts_with("cell_"))
        })
        .collect();
    let exact: BTreeSet<_> = sets
        .iter()
        .filter(|set| set.get("name").and_then(|v| v.as_str()) == Some("lease4"))
        .filter_map(|set| set.get("table").and_then(|v| v.as_str()))
        .collect();
    for set in sets {
        let name = set.get("name").and_then(|v| v.as_str());
        let table = set
            .get("table")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        if name != Some("lease4") && (name != Some("protected4") || exact.contains(table)) {
            continue;
        }
        occupied.extend(
            set.get("elem")
                .and_then(|v| v.as_array())
                .into_iter()
                .flatten()
                .filter_map(|ip| ip.as_str()?.parse::<Ipv4Addr>().ok())
                .filter_map(|ip| Ipv4Net::new(ip, 32).ok()),
        );
    }
    Ok(occupied)
}

/// Supervisor-owned network. Close only before VMM spawn or after confirmed exit.
pub struct NetworkLease {
    proxy: Option<Child>,
    proxy_log: Option<thread::JoinHandle<io::Result<()>>>,
    gateway: Option<Child>,
    gateway_log: Option<thread::JoinHandle<io::Result<()>>>,
    parent: File,
    _reservation: UnixListener,
    lease: Lease,
    directory: PathBuf,
    dns: Option<Child>,
    dns_log: Option<thread::JoinHandle<io::Result<()>>>,
    before_vmm: bool,
    closed: bool,
}

/// What an attempt's network namespace provides to its guest.
pub struct NetworkPlan {
    /// Node DNS, protected addresses, and budgets.
    pub options: NetworkOptions,
    /// Forward guest traffic to public destinations.
    pub public: bool,
    /// Private services the guest may reach.
    pub private: Option<Context>,
    /// The host gateway of a restricted or brokered egress policy.
    pub restricted: Option<super::gateway::Context>,
    /// Also serve the egress proxy on this socket, for a container that
    /// reaches it over its channel instead of a TAP device. With `public`, the
    /// proxy then serves public destinations.
    pub proxy_socket: Option<PathBuf>,
}

impl NetworkLease {
    /// Prepare the attempt's network namespace from its single-threaded
    /// supervisor. Without `public`, the guest reaches only the gateway and
    /// private services it is granted.
    pub fn start(
        directory: &Path,
        attempt: AttemptId,
        tap_uid: u32,
        plan: NetworkPlan,
    ) -> io::Result<Self> {
        let NetworkPlan {
            options,
            public,
            private: private_context,
            restricted,
            proxy_socket,
        } = plan;
        if private_context
            .as_ref()
            .is_some_and(|private| private.attempt != attempt)
            || restricted.as_ref().is_some_and(|context| {
                context.handle.scope.attempt != attempt
                    || private_context
                        .as_ref()
                        .is_some_and(|private| private.instance != context.handle.scope.instance)
            })
        {
            return Err(io::Error::other("network namespace attempt mismatch"));
        }
        let upstream = public || restricted.is_some();
        options.validate()?;
        let root = directory
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| io::Error::other("invalid network attempt directory"))?;
        match super::protection::read(root) {
            Ok(addresses) if addresses.contains(&options.dns_upstream) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "network DNS upstream is protected",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // Standalone network owners use the same helper contract as Cell roles.
                super::protection::publish(
                    root,
                    options.protected_addresses.iter().copied(),
                    Some(options.dns_upstream),
                )?;
            }
            Err(error) => return Err(error),
        }
        preflight_mode(upstream)?;
        if fs::read_dir("/proc/self/task")?.count() != 1 {
            return Err(io::Error::other(
                "network creation requires the single-threaded VM supervisor",
            ));
        }
        if upstream && fs::read_to_string("/proc/sys/net/ipv4/ip_forward")?.trim() != "1" {
            return Err(io::Error::other(
                "public egress requires node IPv4 forwarding to be enabled",
            ));
        }
        command(&[], &["dnsmasq", "--version"], None)?;
        let parent = File::open("/proc/thread-self/ns/net")?;
        let occupied = if upstream {
            occupied_subnets()?
        } else {
            Vec::new()
        };
        let first = u16::from_be_bytes([
            attempt.to_string().as_bytes()[0],
            attempt.to_string().as_bytes()[1],
        ]) % SLOTS;
        let mut selected = None;
        for n in 0..SLOTS {
            let slot = first.wrapping_add(n) % SLOTS;
            let subnet = Ipv4Net::new(address(slot, 0), 30).map_err(io::Error::other)?;
            if occupied
                .iter()
                .any(|net| net.contains(&subnet.network()) || subnet.contains(&net.network()))
            {
                continue;
            }
            let key = format!("cell-egress-slot-{slot}");
            let socket = SocketAddr::from_abstract_name(key.as_bytes())?;
            match UnixListener::bind_addr(&socket) {
                Ok(socket) => {
                    // Recheck while holding the slot. A former owner may have
                    // died and left its table after the first observation.
                    if upstream
                        && occupied_subnets()?.iter().any(|net| {
                            net.contains(&subnet.network()) || subnet.contains(&net.network())
                        })
                    {
                        continue;
                    }
                    selected = Some((slot, socket));
                    break;
                }
                Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
                Err(error) => return Err(error),
            }
        }
        let (slot, reservation) = selected.ok_or_else(|| {
            io::Error::other("no free non-overlapping egress /30 subnet in 100.127.0.0/16")
        })?;
        let lease = Lease {
            schema_version: versions::STATE,
            restricted,
            proxy_socket,
            node_addresses: Vec::new(),
            proxy: None,
            private_context,
            public_egress: public,
            gateway: None,
            attempt,
            host_boot_id: host::boot_id()?,
            parent_namespace: parent.metadata()?.ino(),
            supervisor: host::process_identity(std::process::id())?,
            slot,
            dns: None,
            options,
        };
        host::atomic_json(&directory.join("network.json"), &lease)?;
        let mut network = Self {
            proxy: None,
            proxy_log: None,
            gateway: None,
            gateway_log: None,
            parent,
            _reservation: reservation,
            lease,
            directory: directory.to_owned(),
            dns: None,
            dns_log: None,
            before_vmm: true,
            closed: false,
        };
        network.checkpoint("network_reserved")?;
        unshare(CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
        network.checkpoint("network_namespace")?;
        network.configure(tap_uid)?;
        protection::refresh(&network)?;
        Ok(network)
    }

    fn node_prefix(&self) -> Vec<String> {
        vec![
            "nsenter".into(),
            format!(
                "--net=/proc/{}/fd/{}",
                std::process::id(),
                self.parent.as_raw_fd()
            ),
            "--".into(),
        ]
    }

    fn checkpoint(&self, name: &str) -> io::Result<()> {
        let root = self
            .directory
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| io::Error::other("invalid network attempt directory"))?;
        fault::checkpoint(root, name, self.lease.attempt)
    }

    fn node(&self, args: &[&str], input: Option<&str>) -> io::Result<Vec<u8>> {
        command(&self.node_prefix(), args, input)
    }

    fn configure(&mut self, tap_uid: u32) -> io::Result<()> {
        let mut protected_addresses = String::new();
        if self.lease.public_egress || self.lease.restricted.is_some() {
            let interface = self.lease.interface();
            let owner = self.lease.owner();
            // Linux ignores IFLA_IFALIAS on initial creation. Keep both ends private
            // until the node end is tagged, so every interruption is collectible.
            command(
                &[],
                &[
                    "ip", "link", "add", "uplink0", "type", "veth", "peer", "name", &interface,
                ],
                None,
            )?;
            self.checkpoint("network_link_private")?;
            command(
                &[],
                &["ip", "link", "set", &interface, "alias", &owner],
                None,
            )?;
            self.checkpoint("network_link_tagged")?;
            command(
                &[],
                &[
                    "ip",
                    "link",
                    "set",
                    &interface,
                    "netns",
                    &format!(
                        "/proc/{}/fd/{}",
                        std::process::id(),
                        self.parent.as_raw_fd()
                    ),
                ],
                None,
            )?;
            self.checkpoint("network_link_created")?;
            self.node(
                &[
                    "ip",
                    "addr",
                    "add",
                    &format!("{}/30", self.lease.node_ip()),
                    "dev",
                    &interface,
                ],
                None,
            )?;
            let route: serde_json::Value = serde_json::from_slice(&self.node(
                &[
                    "ip",
                    "-json",
                    "route",
                    "get",
                    &self.lease.options.dns_upstream.to_string(),
                ],
                None,
            )?)?;
            let uplink = route
                .as_array()
                .and_then(|rows| rows.first())
                .and_then(|row| row.get("dev"))
                .and_then(|value| value.as_str())
                .ok_or_else(|| io::Error::other("no node route to the public DNS upstream"))?;
            if uplink.is_empty()
                || uplink.len() > 15
                || !uplink
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
            {
                return Err(io::Error::other("unsupported node uplink name"));
            }
            let addresses: serde_json::Value =
                serde_json::from_slice(&self.node(&["ip", "-json", "-4", "addr", "show"], None)?)?;
            let mut protected: BTreeSet<Ipv4Addr> = self
                .lease
                .options
                .protected_addresses
                .iter()
                .copied()
                .collect();
            for row in addresses.as_array().into_iter().flatten() {
                for addr in row
                    .get("addr_info")
                    .and_then(|v| v.as_array())
                    .into_iter()
                    .flatten()
                {
                    if let Some(addr) = addr.get("local").and_then(|v| v.as_str()) {
                        protected.insert(addr.parse().map_err(io::Error::other)?);
                    }
                }
            }
            if protected.len() > 1024 {
                return Err(io::Error::other("too many protected node addresses"));
            }
            self.lease.node_addresses = protected.iter().copied().collect();
            host::atomic_json(&self.directory.join("network.json"), &self.lease)?;
            let protected = protected
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            protected_addresses.clone_from(&protected);
            let peer = self.lease.peer_ip();
            let node_policy = format!("{BLOCKED}\n table inet {} {{ comment \"{owner}\";
            set lease4 {{ type ipv4_addr; flags constant; elements = {{ {peer} }}; }}
            set blocked4 {{ type ipv4_addr; flags interval; elements = $CELL_BLOCKED4; }}
            set protected4 {{ type ipv4_addr; flags interval; elements = {{ {protected} }}; }}
            ct timeout tcp_lifetime {{ protocol tcp; l3proto ip; policy = {{ time_wait: 120, close: 10 }}; }}
            chain track {{ type filter hook prerouting priority -150; policy accept;
                iifname \"{interface}\" meta l4proto tcp ct timeout set \"tcp_lifetime\"; }}
            chain input {{ type filter hook input priority filter; policy accept; iifname \"{interface}\" drop; }}
            chain forward {{ type filter hook forward priority filter; policy accept;
                iifname \"{interface}\" meta nfproto != ipv4 drop;
                iifname \"{interface}\" ip saddr != {} drop;
                iifname \"{interface}\" ip daddr @blocked4 drop;
                iifname \"{interface}\" ip daddr @protected4 drop;
                oifname \"{interface}\" ip saddr @protected4 drop;
                iifname \"{interface}\" oifname != \"{uplink}\" drop;
                iifname \"{interface}\" ct state invalid drop;
                oifname \"{interface}\" ct state != {{ established, related }} drop;
            }}
            chain postrouting {{ type nat hook postrouting priority srcnat; policy accept;
                iifname \"{interface}\" oifname \"{uplink}\" ip saddr {} masquerade; }}
        }}", self.lease.table(), self.lease.peer_ip(), self.lease.peer_ip());
            self.node(&["nft", "-f", "-"], Some(&node_policy))?;
            self.checkpoint("network_node_policy")?;
            self.node(&["ip", "link", "set", &interface, "up"], None)?;
            for args in [
                vec![
                    "ip".into(),
                    "addr".into(),
                    "add".into(),
                    format!("{}/30", self.lease.peer_ip()),
                    "dev".into(),
                    "uplink0".into(),
                ],
                vec![
                    "ip".into(),
                    "link".into(),
                    "set".into(),
                    "uplink0".into(),
                    "up".into(),
                ],
                vec![
                    "ip".into(),
                    "route".into(),
                    "add".into(),
                    "default".into(),
                    "via".into(),
                    self.lease.node_ip().to_string(),
                ],
            ] {
                command(
                    &[],
                    &args.iter().map(String::as_str).collect::<Vec<_>>(),
                    None,
                )?;
            }
        }
        command(
            &[],
            &[
                "ip",
                "tuntap",
                "add",
                "dev",
                "guest0",
                "mode",
                "tap",
                "user",
                &tap_uid.to_string(),
            ],
            None,
        )?;
        for args in [
            &["ip", "link", "set", "lo", "up"][..],
            &[
                "ip",
                "link",
                "set",
                "guest0",
                "address",
                "02:fc:00:00:00:01",
            ],
            &["ip", "addr", "add", "172.30.0.1/30", "dev", "guest0"],
            &[
                "ip",
                "neigh",
                "replace",
                "172.30.0.2",
                "lladdr",
                "02:fc:00:00:00:02",
                "nud",
                "permanent",
                "dev",
                "guest0",
            ],
            &["sysctl", "-q", "-w", "net.ipv4.ip_forward=1"],
        ] {
            command(&[], args, None)?;
        }
        let policy = if self.lease.public_egress {
            let mut policy = format!(
                "{BLOCKED}\n{}\nadd element inet cell_egress protected4 {{ {protected_addresses} }}",
                Budget::load()?.policy(INSTANCE_POLICY)
            );

            if self.lease.restricted.is_some() {
                policy.push_str("\ninsert rule inet cell_egress input iifname \"guest0\" ip saddr 172.30.0.2 ip daddr 172.30.0.1 tcp dport 3128 accept\n");
            }
            if self.lease.private_context.is_some() {
                policy.push_str("\nadd chain inet cell_egress private_services { type nat hook prerouting priority dstnat; policy accept; }\nadd rule inet cell_egress private_services iifname \"guest0\" ip saddr 172.30.0.2 ip daddr 198.19.0.0/16 meta l4proto tcp redirect to :1054\ninsert rule inet cell_egress input iifname \"guest0\" ip saddr 172.30.0.2 ip daddr 172.30.0.1 tcp dport 1054 accept\n");
            }
            policy
        } else {
            let mut policy = Budget::load()?.policy(include_str!("../../../network/private.nft"));
            if self.lease.restricted.is_some() {
                policy.push_str("\nadd rule inet cell_private input iifname \"guest0\" ip saddr 172.30.0.2 ip daddr 172.30.0.1 tcp dport 3128 accept\nadd rule inet cell_private input iifname \"uplink0\" ct state established,related accept\n");
            }
            policy
        };
        command(&[], &["nft", "-f", "-"], Some(&policy))?;
        self.checkpoint("network_instance_policy")?;
        command(&[], &["ip", "link", "set", "guest0", "up"], None)?;
        let mut dns = Command::new(std::env::current_exe()?)
            .args(["internal", "network-dns"])
            .arg("--state-dir")
            .arg(
                self.directory
                    .parent()
                    .and_then(Path::parent)
                    .ok_or_else(|| io::Error::other("invalid attempt path"))?,
            )
            .arg("--attempt")
            .arg(self.lease.attempt.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        self.dns_log = Some(crate::supervisor::capture(
            dns.stdout
                .take()
                .ok_or_else(|| io::Error::other("missing DNS stdout"))?,
            dns.stderr
                .take()
                .ok_or_else(|| io::Error::other("missing DNS stderr"))?,
            self.directory.join("dns-log.json"),
        ));
        self.lease.dns = Some(host::process_identity(dns.id())?);
        if let Err(error) = host::atomic_json(&self.directory.join("network.json"), &self.lease) {
            let _ = dns.kill();
            let _ = dns.wait();
            return Err(error);
        }
        self.dns = Some(dns);
        let deadline = Instant::now() + Duration::from_secs(3);
        while TcpStream::connect_timeout(
            &"172.30.0.1:53".parse().map_err(io::Error::other)?,
            Duration::from_millis(20),
        )
        .is_err()
        {
            self.check()?;
            if Instant::now() >= deadline {
                return Err(io::Error::other("DNS startup deadline expired"));
            }
            thread::sleep(Duration::from_millis(10));
        }
        self.checkpoint("network_dns_ready")?;
        if self.lease.private_context.is_some() {
            let mut child = Command::new(std::env::current_exe()?)
                .args(["internal", "network-gateway"])
                .arg("--state-dir")
                .arg(
                    self.directory
                        .parent()
                        .and_then(Path::parent)
                        .ok_or_else(|| io::Error::other("invalid attempt path"))?,
                )
                .arg("--attempt")
                .arg(self.lease.attempt.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()?;
            self.gateway_log = Some(crate::supervisor::capture(
                child
                    .stdout
                    .take()
                    .ok_or_else(|| io::Error::other("missing gateway stdout"))?,
                child
                    .stderr
                    .take()
                    .ok_or_else(|| io::Error::other("missing gateway stderr"))?,
                self.directory.join("private-gateway-log.json"),
            ));
            self.lease.gateway = Some(host::process_identity(child.id())?);
            self.gateway = Some(child);
            host::atomic_json(&self.directory.join("network.json"), &self.lease)?;
            let deadline = Instant::now() + Duration::from_secs(3);
            while TcpStream::connect_timeout(
                &"172.30.0.1:1054".parse().map_err(io::Error::other)?,
                Duration::from_millis(20),
            )
            .is_err()
            {
                self.check()?;
                if Instant::now() >= deadline {
                    return Err(io::Error::other("private gateway startup deadline expired"));
                }
                thread::sleep(Duration::from_millis(10));
            }
            self.checkpoint("network_gateway_ready")?;
        }
        if self.lease.proxied() {
            self.start_proxy()?;
        }
        Ok(())
    }

    fn start_proxy(&mut self) -> io::Result<()> {
        let root = self
            .directory
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| io::Error::other("invalid attempt path"))?;
        let child = Command::new(std::env::current_exe()?)
            .args(["internal", "network-proxy"])
            .arg("--state-dir")
            .arg(root)
            .arg("--attempt")
            .arg(self.lease.attempt.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        self.proxy = Some(child);
        let child = self
            .proxy
            .as_mut()
            .ok_or_else(|| io::Error::other("proxy child missing"))?;
        self.lease.proxy = Some(host::process_identity(child.id())?);
        self.proxy_log = Some(crate::supervisor::capture(
            child
                .stdout
                .take()
                .ok_or_else(|| io::Error::other("missing proxy stdout"))?,
            child
                .stderr
                .take()
                .ok_or_else(|| io::Error::other("missing proxy stderr"))?,
            self.directory.join("proxy-log.json"),
        ));
        host::atomic_json(&self.directory.join("network.json"), &self.lease)?;
        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect_timeout(
            &super::gateway::PROXY_ADDRESS
                .parse()
                .map_err(io::Error::other)?,
            Duration::from_millis(20),
        )
        .is_err()
        {
            self.check()?;
            if Instant::now() >= deadline {
                return Err(io::Error::other(
                    "restricted proxy startup deadline expired",
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
        self.checkpoint("network_proxy_ready")
    }

    /// Mark the point after which kernel resources require VMM termination proof.
    pub fn vmm_started(&mut self) {
        self.before_vmm = false;
    }

    /// Fail the VM when its trusted resolver disappears.
    pub fn check(&mut self) -> io::Result<()> {
        if let Some(child) = &mut self.proxy
            && child.try_wait()?.is_some()
        {
            return Err(io::Error::other("restricted proxy exited"));
        }
        if let Some(child) = &mut self.gateway
            && child.try_wait()?.is_some()
        {
            return Err(io::Error::other("private service gateway exited"));
        }
        if let Some(dns) = &mut self.dns
            && dns.try_wait()?.is_some()
        {
            self.finish_log()?;
            let detail = host::read_json::<RetainedLog>(&self.directory.join("dns-log.json"))
                .map(|log| {
                    String::from_utf8_lossy(&log.bytes[log.bytes.len().saturating_sub(4096)..])
                        .escape_debug()
                        .to_string()
                })
                .unwrap_or_default();
            return Err(io::Error::other(format!(
                "instance DNS service exited: {detail}"
            )));
        }
        Ok(())
    }

    /// Release DNS and kernel resources after VMM termination has been confirmed.
    pub fn close(&mut self) -> io::Result<()> {
        if self.closed {
            return Ok(());
        }
        if let Some(child) = &mut self.proxy {
            host::atomic_json(&self.directory.join("proxy-stop.json"), &true)?;
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                if let Some(status) = child.try_wait()? {
                    child.wait()?;
                    if !status.success() {
                        return Err(io::Error::other(
                            "restricted proxy cleanup remains uncertain",
                        ));
                    }
                    break;
                }
                if Instant::now() >= deadline {
                    child.kill()?;
                    child.wait()?;
                    return Err(io::Error::other(
                        "restricted proxy cleanup deadline expired",
                    ));
                }
                thread::sleep(Duration::from_millis(10));
            }
            self.proxy.take();
        }
        if let Some(log) = self.proxy_log.take() {
            log.join()
                .map_err(|_| io::Error::other("proxy log capture failed"))??;
        }
        if let Some(mut child) = self.gateway.take() {
            if child.try_wait()?.is_none() {
                child.kill()?;
            }
            child.wait()?;
        }
        if let Some(log) = self.gateway_log.take() {
            log.join()
                .map_err(|_| io::Error::other("gateway log capture failed"))??;
        }
        if let Some(mut dns) = self.dns.take() {
            if dns.try_wait()?.is_none() {
                dns.kill()?;
            }
            dns.wait()?;
        }
        self.finish_log()?;
        self.checkpoint("network_dns_stopped")?;
        // Keep namespace teardown from deleting the veth between the node-side
        // ownership lookup and explicit deletion after setns.
        let _private_namespace = File::open("/proc/thread-self/ns/net")?;
        setns(&self.parent, CloneFlags::CLONE_NEWNET).map_err(io::Error::from)?;
        cleanup_lease(&self.lease, Some(&self.directory))?;
        self.closed = true;
        Ok(())
    }

    fn finish_log(&mut self) -> io::Result<()> {
        if let Some(log) = self.dns_log.take() {
            log.join()
                .map_err(|_| io::Error::other("DNS log capture failed"))??;
        }
        Ok(())
    }
}

impl Drop for NetworkLease {
    fn drop(&mut self) {
        if self.before_vmm {
            let _ = self.close();
        }
        // A failed graceful close still owns its children. Never detach them.
        if !self.closed {
            if let Some(mut child) = self.proxy.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
            if let Some(log) = self.proxy_log.take() {
                let _ = log.join();
            }
            if let Some(mut child) = self.gateway.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
            if let Some(log) = self.gateway_log.take() {
                let _ = log.join();
            }
            if let Some(mut dns) = self.dns.take() {
                let _ = dns.kill();
                let _ = dns.wait();
                let _ = self.finish_log();
            }
        }
    }
}

/// Clean an attempt only after the caller confirmed its supervisor and VMM dead.
pub fn cleanup(directory: &Path, attempt: AttemptId) -> io::Result<()> {
    let lease: Lease = match host::read_json(&directory.join("network.json")) {
        Ok(value) => value,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if lease.attempt != attempt || lease.schema_version != versions::STATE || lease.slot >= SLOTS {
        return Err(io::Error::other("invalid network lease ownership"));
    }
    if lease.host_boot_id != host::boot_id()? {
        return Ok(());
    }
    if host::process_is_live(&lease.supervisor)? {
        return Err(io::Error::other("network supervisor remains live"));
    }
    if let Some(proxy) = &lease.proxy {
        host::terminate_process(proxy)?;
        let deadline = Instant::now() + Duration::from_secs(2);
        while host::process_is_live(proxy)? {
            if Instant::now() >= deadline {
                return Err(io::Error::other(
                    "restricted proxy termination remains uncertain",
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
    if let Some(gateway) = &lease.gateway {
        host::terminate_process(gateway)?;
        let deadline = Instant::now() + Duration::from_secs(2);
        while host::process_is_live(gateway)? {
            if Instant::now() >= deadline {
                return Err(io::Error::other(
                    "private gateway termination remains uncertain",
                ));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
    if let Some(dns) = &lease.dns {
        host::terminate_process(dns)?;
        let deadline = Instant::now() + Duration::from_secs(2);
        while host::process_is_live(dns)? {
            if Instant::now() >= deadline {
                return Err(io::Error::other("DNS termination remains uncertain"));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
    cleanup_lease(&lease, None)
}

fn cleanup_lease(lease: &Lease, checkpoint_directory: Option<&Path>) -> io::Result<()> {
    if !lease.public_egress && lease.restricted.is_none() {
        return Ok(());
    }
    if File::open("/proc/thread-self/ns/net")?.metadata()?.ino() != lease.parent_namespace {
        return Err(io::Error::other(
            "network lease belongs to another node namespace",
        ));
    }
    let links: serde_json::Value =
        serde_json::from_slice(&command(&[], &["ip", "-json", "link", "show"], None)?)?;
    if let Some(link) = links.as_array().into_iter().flatten().find(|link| {
        link.get("ifname").and_then(|v| v.as_str()) == Some(lease.interface().as_str())
    }) {
        if link.get("ifalias").and_then(|v| v.as_str()) != Some(lease.owner().as_str()) {
            return Err(io::Error::other(
                "refusing to delete a network interface with different ownership",
            ));
        }
        command(&[], &["ip", "link", "delete", &lease.interface()], None)?;
    }
    let checkpoint = |name| -> io::Result<()> {
        if let Some(directory) = checkpoint_directory {
            let root = directory
                .parent()
                .and_then(Path::parent)
                .ok_or_else(|| io::Error::other("invalid network attempt directory"))?;
            fault::checkpoint(root, name, lease.attempt)?;
        }
        Ok(())
    };
    checkpoint("network_link_deleted")?;
    let tables: serde_json::Value =
        serde_json::from_slice(&command(&[], &["nft", "-json", "list", "tables"], None)?)?;
    let present = tables
        .get("nftables")
        .and_then(|v| v.as_array())
        .into_iter()
        .flatten()
        .any(|row| {
            row.get("table").is_some_and(|table| {
                table.get("name").and_then(|v| v.as_str()) == Some(lease.table().as_str())
                    && table.get("family").and_then(|v| v.as_str()) == Some("inet")
            })
        });
    if present {
        let table: serde_json::Value = serde_json::from_slice(&command(
            &[],
            &["nft", "-json", "list", "table", "inet", &lease.table()],
            None,
        )?)?;
        let owned = table
            .get("nftables")
            .and_then(|v| v.as_array())
            .into_iter()
            .flatten()
            .any(|row| {
                row.get("table")
                    .and_then(|v| v.get("comment"))
                    .and_then(|v| v.as_str())
                    == Some(lease.owner().as_str())
            });
        if !owned {
            return Err(io::Error::other(
                "refusing to delete a network table with different ownership",
            ));
        }
        if let Some(declared) = table
            .get("nftables")
            .and_then(|rows| rows.as_array())
            .into_iter()
            .flatten()
            .filter_map(|row| row.get("set"))
            .find(|set| set.get("name").and_then(|name| name.as_str()) == Some("lease4"))
            && declared.get("elem") != Some(&serde_json::json!([lease.peer_ip().to_string()]))
        {
            return Err(io::Error::other(
                "network lease uplink does not match its owned table",
            ));
        }
        // The table pins this subnet throughout deletion, including after a
        // supervisor dies and its abstract socket and interface disappear.
        command(
            &[],
            &[
                "conntrack",
                "--delete",
                "--orig-src",
                &lease.peer_ip().to_string(),
                "--family",
                "ipv4",
            ],
            None,
        )?;
        checkpoint("network_conntrack_deleted")?;
        command(
            &[],
            &["nft", "delete", "table", "inet", &lease.table()],
            None,
        )?;
    }
    checkpoint("network_table_deleted")?;
    Ok(())
}

/// Run the node-selected resolver in the supervisor's private network namespace.
fn helper_lease(root: &Path, attempt: AttemptId) -> io::Result<Lease> {
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    let directory = root.join("attempts").join(attempt.to_string());
    let lease: Lease = host::read_json(&directory.join("network.json"))?;
    if lease.attempt != attempt
        || lease.host_boot_id != host::boot_id()?
        || !host::process_is_live(&lease.supervisor)?
        || rustix::process::getppid().map(|p| p.as_raw_pid() as u32) != Some(lease.supervisor.pid)
        || File::open("/proc/thread-self/ns/net")?.metadata()?.ino()
            != File::open(format!("/proc/{}/ns/net", lease.supervisor.pid))?
                .metadata()?
                .ino()
    {
        return Err(io::Error::other("DNS supervisor ownership changed"));
    }
    Ok(lease)
}

/// Run the egress HTTP helper in the already installed attempt namespace.
/// The synchronous CLI entry point establishes ownership before creating a runtime.
pub fn run_proxy(root: &Path, attempt: AttemptId) -> io::Result<()> {
    use super::gateway::Authority as _;

    let lease = helper_lease(root, attempt)?;
    if !lease.proxied() {
        return Err(io::Error::other("proxy has no restricted context"));
    }
    if lease
        .restricted
        .as_ref()
        .is_some_and(|context| context.handle.scope.attempt != attempt)
    {
        return Err(io::Error::other("invalid restricted proxy owner"));
    }
    for (resource, limit) in [
        (
            rustix::process::Resource::As,
            super::gateway::MEMORY_MIB * 1024 * 1024,
        ),
        (rustix::process::Resource::Nofile, 512),
        (rustix::process::Resource::Core, 0),
    ] {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
            resource,
            rustix::process::Rlimit {
                current: Some(inherited.current.map_or(limit, |value| value.min(limit))),
                maximum: Some(inherited.maximum.map_or(limit, |value| value.min(limit))),
            },
        )?;
    }
    let directory = root.join("attempts").join(attempt.to_string());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let authority = match lease.restricted {
                Some(context) => {
                    let authority = Arc::new(super::gateway::LocalAuthority::new(
                        context.api_socket,
                        context.handle,
                    ));
                    // Disk preparation can outlive initial authority. Renew the same
                    // grant, preserving cumulative charges, before binding the guest listener.
                    authority
                        .request(super::grants::Action::Renew {
                            request_id: RequestId::new(),
                        })
                        .await?;
                    authority.request(super::grants::Action::Snapshot).await?;
                    Some(authority)
                }
                None => None,
            };
            let resolver =
                super::resolver::Resolver::create(&lease.options, &lease.node_addresses)?
                    .with_node_protection(root)?;
            let tcp = tokio::net::TcpListener::bind(super::gateway::PROXY_ADDRESS).await?;
            let unix = lease
                .proxy_socket
                .as_deref()
                .map(|path| {
                    match fs::remove_file(path) {
                        Err(error) if error.kind() != io::ErrorKind::NotFound => {
                            return Err(error);
                        }
                        _ => {}
                    }
                    tokio::net::UnixListener::bind(path)
                })
                .transpose()?;
            let proxy = if unix.is_some() {
                super::gateway::CONTAINER_PROXY_ADDRESS
            } else {
                super::gateway::PROXY_ADDRESS
            };
            let listeners = super::gateway::Listeners {
                tcp,
                unix,
                proxy: proxy.to_owned(),
            };
            let stop = tokio_util::sync::CancellationToken::new();
            let serving = async {
                match authority {
                    Some(authority) => {
                        super::gateway::serve(listeners, resolver, authority, stop.clone()).await
                    }
                    None => super::gateway::serve_public(listeners, resolver, stop.clone()).await,
                }
            };
            tokio::pin!(serving);
            let stopping = async {
                loop {
                    match fs::metadata(directory.join("proxy-stop.json")) {
                        Ok(_) => return Ok::<_, io::Error>(()),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => return Err(error),
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            };
            tokio::select! {
                result = &mut serving => result,
                result = stopping => {
                    stop.cancel();
                    let cleanup = serving.await;
                    result.and(cleanup)
                }
            }
        })
}
/// Run the source-scoped TCP gateway in its supervisor-owned namespace.
pub fn run_gateway(root: &Path, attempt: AttemptId) -> io::Result<()> {
    let lease = helper_lease(root, attempt)?;
    crate::private_network::gateway::run(
        lease
            .private_context
            .ok_or_else(|| io::Error::other("private gateway has no attachment"))?,
    )
}

/// Run the owned resolver for public or private guest networking.
pub fn run_dns(root: &Path, attempt: AttemptId) -> io::Result<()> {
    let lease = helper_lease(root, attempt)?;
    // Debug mode processes TCP synchronously and lets a stalled client block UDP.
    // PID 1 death kills every TCP worker; --kill-child ties it to our owner.
    let budget = Budget::load()?;
    for (resource, limit) in [
        (
            rustix::process::Resource::As,
            u64::from(budget.dns_address_space_mib) * 1024 * 1024,
        ),
        (
            rustix::process::Resource::Nofile,
            u64::from(budget.dns_descriptors),
        ),
        (rustix::process::Resource::Core, 0),
    ] {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
            resource,
            rustix::process::Rlimit {
                current: Some(inherited.current.map_or(limit, |value| value.min(limit))),
                maximum: Some(inherited.maximum.map_or(limit, |value| value.min(limit))),
            },
        )?;
    }
    let mut command = Command::new("unshare");
    command
        .args([
            "--pid",
            "--fork",
            "--kill-child=SIGKILL",
            "--",
            "dnsmasq",
            "--keep-in-foreground",
            "--pid-file=",
            // Keep the helper's execution identity, including rootless nodes
            // with only one mapped UID. Never consult ambient user/group names.
            "--user=",
            "--group=",
            "--conf-file=/dev/null",
            "--no-hosts",
            "--no-resolv",
            "--no-poll",
            "--no-ident",
            "--listen-address=172.30.0.1",
            "--bind-interfaces",
            "--cache-size=256",
            "--dns-forward-max=16",
            "--edns-packet-max=1232",
            "--fast-dns-retry=1000,3000",
            "--log-facility=-",
        ])
        .arg(format!("--max-tcp-connections={}", budget.dns_tcp_workers));
    if lease.public_egress {
        command.arg(format!("--server={}#53", lease.options.dns_upstream));
    } else {
        command.arg("--local=/#/");
    }
    if let Some(context) = &lease.private_context {
        for service in &context.network.services {
            command.arg(format!("--local=/{}/", service.name));
            if context
                .attachment
                .allow
                .iter()
                .any(|p| p.service == service.name)
            {
                command.arg(format!(
                    "--host-record={},{}",
                    service.name, service.address
                ));
            }
        }
    }
    Err(command.exec())
}

fn command(prefix: &[String], args: &[&str], input: Option<&str>) -> io::Result<Vec<u8>> {
    let deleting_connections = args.starts_with(&["conntrack", "--delete"]);
    let mut stdin = tempfile::tempfile()?;
    stdin.write_all(input.unwrap_or_default().as_bytes())?;
    stdin.seek(SeekFrom::Start(0))?;
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    let mut all = prefix
        .iter()
        .map(String::as_str)
        .chain(args.iter().copied());
    let name = all
        .next()
        .ok_or_else(|| io::Error::other("empty network command"))?;
    let mut child = Command::new(name)
        .args(all)
        .env("LC_ALL", "C")
        .stdin(stdin)
        .stdout(if deleting_connections {
            Stdio::null()
        } else {
            Stdio::from(stdout.try_clone()?)
        })
        .stderr(stderr.try_clone()?)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            return Err(io::Error::other(format!(
                "network command {name} timed out"
            )));
        }
        thread::sleep(Duration::from_millis(5));
    };
    stdout.seek(SeekFrom::Start(0))?;
    stderr.seek(SeekFrom::Start(0))?;
    let mut output = Vec::new();
    stdout.take(MAX_OUTPUT + 1).read_to_end(&mut output)?;
    let mut error = Vec::new();
    stderr.take(4097).read_to_end(&mut error)?;
    let message = String::from_utf8_lossy(&error);
    let empty_deletion = deleting_connections
        && status.code() == Some(1)
        && message.trim_end().lines().count() == 1
        && message.starts_with("conntrack v")
        && message
            .trim_end()
            .ends_with("(conntrack-tools): 0 flow entries have been deleted.");
    if (!status.success() && !empty_deletion) || output.len() as u64 > MAX_OUTPUT {
        return Err(io::Error::other(format!(
            "network command {name} failed ({status}): {}",
            String::from_utf8_lossy(&error).escape_debug()
        )));
    }
    Ok(output)
}
