use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    net::{IpAddr, Ipv4Addr},
    num::NonZeroU32,
};

use capsid_model::edge::addresses::{Bgp, BgpPassword, BgpSession, Community, Peer};
use ipnet::IpNet;

use crate::host::name_part;

// What BIRD says of a session that is up.
pub(crate) const ESTABLISHED: &str = "Established";

// One BGP session, which the records that name its peer have in common.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Session {
    local: IpAddr,

    settings: Settings,

    prefixes: BTreeMap<IpNet, BTreeSet<Community>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Settings {
    asn: NonZeroU32,

    peer_asn: NonZeroU32,

    multihop: Option<u8>,

    hold_seconds: u16,

    bfd: bool,

    password: Option<BgpPassword>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    router_id: Ipv4Addr,

    sessions: BTreeMap<IpAddr, Session>,

    // The prefixes that the edge serves now.
    routes: BTreeSet<IpNet>,
}

impl Config {
    // `identity` sets this router apart from the others of its AS.
    pub(crate) fn new(identity: u32) -> Self {
        Self {
            router_id: Ipv4Addr::from(identity.max(1)),
            sessions: BTreeMap::new(),
            routes: BTreeSet::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.sessions.is_empty()
    }

    pub(crate) fn serve(&mut self, prefix: IpNet) {
        self.routes.insert(prefix);
    }

    // Announces `prefix` to `peer`, found at `address`, over the session that
    // another record may have with it. `false` if that one has other settings.
    pub(crate) fn announce(
        &mut self,
        address: IpAddr,
        local: IpAddr,
        bgp: &Bgp,
        peer: &Peer,
        password: Option<&BgpPassword>,
        prefix: IpNet,
    ) -> bool {
        let settings = Settings {
            asn: bgp.asn,
            peer_asn: peer.asn,
            multihop: peer.multihop,
            hold_seconds: bgp.hold_seconds,
            bfd: bgp.bfd,
            password: password.cloned(),
        };
        let session = self.sessions.entry(address).or_insert_with(|| Session {
            local,
            settings: settings.clone(),
            prefixes: BTreeMap::new(),
        });
        if session.settings != settings {
            return false;
        }

        session
            .prefixes
            .entry(prefix)
            .or_default()
            .extend(&bgp.communities);
        true
    }
}

impl fmt::Display for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            formatter,
            "log stderr {{ warning, error, auth, fatal, bug }};"
        )?;
        writeln!(formatter, "router id {};", self.router_id)?;
        writeln!(formatter, "protocol device {{}}")?;
        if self.sessions.values().any(|session| session.settings.bfd) {
            writeln!(formatter, "protocol bfd {{}}")?;
        }

        for ipv4 in [true, false] {
            let family = family(ipv4);
            writeln!(formatter, "protocol static shared_{family} {{")?;
            writeln!(formatter, "  {family};")?;
            for route in self
                .routes
                .iter()
                .filter(|route| route.addr().is_ipv4() == ipv4)
            {
                writeln!(formatter, "  route {route} unreachable;")?;
            }

            writeln!(formatter, "}}")?;
        }

        for (peer, session) in &self.sessions {
            session.write(formatter, *peer)?;
        }
        Ok(())
    }
}

fn family(ipv4: bool) -> &'static str {
    if ipv4 { "ipv4" } else { "ipv6" }
}

impl Session {
    fn write(&self, formatter: &mut fmt::Formatter<'_>, peer: IpAddr) -> fmt::Result {
        let Settings {
            asn,
            peer_asn,
            multihop,
            hold_seconds,
            bfd,
            password,
        } = &self.settings;
        writeln!(formatter, "protocol bgp {} {{", protocol(peer))?;
        writeln!(formatter, "  local {} as {asn};", self.local)?;
        writeln!(formatter, "  neighbor {peer} as {peer_asn};")?;
        match multihop {
            Some(hops) => writeln!(formatter, "  multihop {hops};")?,
            None => writeln!(formatter, "  direct;")?,
        }

        // Without this, BIRD listens for sessions on every address of the host.
        writeln!(formatter, "  strict bind;")?;
        // A router that keeps the routes of an edge which stopped would send
        // clients to it.
        writeln!(formatter, "  graceful restart off;")?;
        writeln!(formatter, "  hold time {hold_seconds};")?;
        writeln!(formatter, "  keepalive time {};", hold_seconds / 3)?;
        writeln!(formatter, "  connect delay time 1;")?;
        writeln!(formatter, "  connect retry time 5;")?;
        writeln!(formatter, "  error wait time 2, 30;")?;
        if *bfd {
            writeln!(formatter, "  bfd;")?;
        }

        if let Some(password) = password {
            writeln!(formatter, "  password \"{}\";", password.as_str())?;
        }

        writeln!(formatter, "  {} {{", family(peer.is_ipv4()))?;
        writeln!(formatter, "    import none;")?;
        writeln!(formatter, "    export filter {{")?;
        for (prefix, communities) in &self.prefixes {
            writeln!(formatter, "      if net = {prefix} then {{")?;
            for community in communities {
                match community {
                    Community::Standard(asn, value) => {
                        writeln!(formatter, "        bgp_community.add(({asn}, {value}));")?;
                    }
                    Community::Large(asn, first, second) => writeln!(
                        formatter,
                        "        bgp_large_community.add(({asn}, {first}, {second}));"
                    )?,
                }
            }

            writeln!(formatter, "        accept;")?;
            writeln!(formatter, "      }}")?;
        }

        writeln!(formatter, "      reject;")?;
        writeln!(formatter, "    }};")?;
        writeln!(formatter, "  }};")?;
        writeln!(formatter, "}}")
    }
}

fn protocol(peer: IpAddr) -> String {
    format!("peer_{}", name_part(peer))
}

// Whether `birdc configure` says that BIRD follows its file now, or will once an
// earlier change is through.
pub(crate) fn reconfigured(answer: &str) -> bool {
    answer.lines().any(|line| {
        line.starts_with("Reconfigured")
            || line.starts_with("Reconfiguration") && !line.contains("ignored")
    })
}

// The state of the session with each peer, from `birdc show protocols`: a line
// has the name, the protocol, its table, its state, since when, and for BGP
// what the session does.
pub(crate) fn sessions(peers: impl Iterator<Item = IpAddr>, shown: &str) -> Vec<BgpSession> {
    let lines: BTreeMap<&str, Vec<&str>> = shown
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            let name = words.next()?;
            Some((name, words.collect()))
        })
        .collect();
    peers
        .map(|peer| {
            let state = lines
                .get(protocol(peer).as_str())
                .and_then(|words| words.get(4..))
                .filter(|words| !words.is_empty())
                .map_or_else(|| "Starting".to_owned(), |words| words.join(" "));
            BgpSession { peer, state }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::edge::addresses::{AddressSpec, Sharing};

    use super::*;

    fn bgp(settings: serde_json::Value) -> Result<Bgp> {
        let spec: AddressSpec = serde_json::from_value(serde_json::json!({
            "address": "203.0.113.10",
            "bgp": settings,
        }))?;
        match spec.sharing {
            Sharing::Bgp(bgp) => Ok(bgp),
            Sharing::Floating(_) => Err("not shared by BGP".into()),
        }
    }

    #[test]
    fn test_a_configuration_announces_what_the_edge_serves() -> Result {
        let mut config = Config::new(0x0a00_0102);
        let (web, api): (IpNet, IpNet) = ("203.0.113.10/32".parse()?, "198.51.100.0/24".parse()?);
        let gateway = bgp(serde_json::json!({
            "asn": 65512, "peers": [{"address": "gateway", "asn": 65512}],
        }))?;
        let far = bgp(serde_json::json!({
            "asn": 65001,
            "peers": [{"address": "169.254.169.254", "asn": 64515, "multihop": 2}],
            "communities": ["64515:6000", "4200000000:1:2"],
            "bfd": true,
        }))?;
        let v6 = bgp(serde_json::json!({
            "asn": 65001, "peers": [{"address": "2001:db8:1::1", "asn": 64515}],
        }))?;
        let local = "10.0.1.2".parse()?;
        let password = BgpPassword::create("hunter2#;{}")?;
        let near: IpAddr = "10.0.1.1".parse()?;
        assert!(config.announce(near, local, &gateway, &gateway.peers[0], None, web));
        assert!(config.announce(near, local, &gateway, &gateway.peers[0], None, api));
        // The same router, with other settings.
        assert!(!config.announce(near, local, &far, &far.peers[0], None, web));
        assert!(config.announce(
            "169.254.169.254".parse()?,
            local,
            &far,
            &far.peers[0],
            Some(&password),
            web
        ));
        assert!(config.announce(
            "2001:db8:1::1".parse()?,
            "2001:db8:1::2".parse()?,
            &v6,
            &v6.peers[0],
            None,
            "2001:db8:ff::10/128".parse()?
        ));
        config.serve(web);
        assert_eq!(config.to_string(), include_str!("testdata/bird.conf"));
        Ok(())
    }

    #[test]
    fn test_bird_says_whether_it_follows_its_file() {
        let read = "BIRD 2.19.4 ready.\nReading configuration from bird.conf\n";
        for (answer, followed) in [
            ("Reconfigured", true),
            ("Reconfiguration in progress", true),
            (
                "Reconfiguration already in progress, queueing new config",
                true,
            ),
            ("Reconfiguration ignored, shutting down", false),
            ("bird.conf:7:3 syntax error, unexpected '}'", false),
        ] {
            assert_eq!(
                reconfigured(&format!("{read}{answer}\n")),
                followed,
                "{answer}"
            );
        }
    }

    #[test]
    fn test_the_state_of_each_session_is_read_by_its_peer() -> Result {
        let shown = "BIRD 2.19.4 ready.\n\
            Name       Proto      Table      State  Since         Info\n\
            device1    Device     ---        up     12:00:00.000  \n\
            peer_10_0_1_1 BGP     ---        up     12:00:01.000  Established   \n\
            peer_10_0_2_1 BGP     ---        start  12:00:01.000  Active        Socket: Connection refused\n";
        let peers: [IpAddr; 3] = [
            "10.0.1.1".parse()?,
            "10.0.2.1".parse()?,
            "10.0.3.1".parse()?,
        ];
        let states: Vec<_> = sessions(peers.into_iter(), shown)
            .into_iter()
            .map(|session| session.state)
            .collect();
        assert_eq!(
            states,
            [ESTABLISHED, "Active Socket: Connection refused", "Starting"]
        );
        Ok(())
    }
}
