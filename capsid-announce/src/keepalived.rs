use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Read as _},
    net::IpAddr,
    os::unix::fs::OpenOptionsExt as _,
    path::{Path, PathBuf},
};

use capsid_core::{IgnoreNotFound as _, units::SECOND_MS};
use capsid_error::Result;
use capsid_model::edge::addresses::Floating;
use ipnet::IpNet;
use rustix::fs::{CWD, Mode, OFlags, mkfifoat};

const GROUP: &str = "shared_";

// The floating addresses, by the ID of their VRRP group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Config {
    directory: PathBuf,

    groups: BTreeMap<u8, Group>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Group {
    address: IpAddr,

    interface: String,

    interval_ms: u32,
}

impl Config {
    pub(crate) fn new(directory: &Path) -> Self {
        Self {
            directory: directory.to_owned(),
            groups: BTreeMap::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    pub(crate) fn join(&mut self, address: IpAddr, interface: &str, floating: &Floating) {
        self.groups.insert(
            floating.router_id,
            Group {
                address,
                interface: interface.to_owned(),
                interval_ms: floating.interval_ms,
            },
        );
    }
}

impl fmt::Display for Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(formatter, "global_defs {{")?;
        // Hosts that missed the first announcement of a new holder learn it
        // from the next.
        writeln!(formatter, "  vrrp_garp_master_refresh 10")?;
        writeln!(
            formatter,
            "  vrrp_notify_fifo \"{}\"",
            event_file(&self.directory).display()
        )?;
        writeln!(formatter, "}}")?;
        for (router_id, group) in &self.groups {
            writeln!(formatter, "track_file serving_{router_id} {{")?;
            writeln!(
                formatter,
                "  file \"{}\"",
                track_file(&self.directory, *router_id).display()
            )?;
            writeln!(formatter, "  weight 0")?;
            writeln!(formatter, "}}")?;
            writeln!(formatter, "vrrp_instance {GROUP}{router_id} {{")?;
            writeln!(formatter, "  version 3")?;
            writeln!(formatter, "  state BACKUP")?;
            writeln!(formatter, "  nopreempt")?;
            writeln!(formatter, "  interface {}", group.interface)?;
            writeln!(formatter, "  virtual_router_id {router_id}")?;
            writeln!(formatter, "  priority 100")?;
            writeln!(
                formatter,
                "  advert_int {}.{:02}",
                u64::from(group.interval_ms) / SECOND_MS,
                u64::from(group.interval_ms) % SECOND_MS / 10
            )?;
            writeln!(formatter, "  virtual_ipaddress {{")?;
            writeln!(
                formatter,
                "    {} dev {}",
                IpNet::from(group.address),
                group.interface
            )?;
            writeln!(formatter, "  }}")?;
            writeln!(formatter, "  track_file {{")?;
            writeln!(formatter, "    serving_{router_id}")?;
            writeln!(formatter, "  }}")?;
            writeln!(formatter, "}}")?;
        }
        Ok(())
    }
}

// keepalived takes part in a group while its file says 0.
pub(crate) fn track_file(directory: &Path, router_id: u8) -> PathBuf {
    directory.join(format!("group-{router_id}"))
}

fn event_file(directory: &Path) -> PathBuf {
    directory.join("events")
}

// The groups whose address keepalived says this host holds. That the address is
// on the interface doesn't prove it: the helper itself may have kept it there.
pub(crate) struct Held {
    events: File,

    unread: Vec<u8>,

    groups: BTreeSet<u8>,
}

impl Held {
    pub(crate) fn create(directory: &Path) -> Result<Self> {
        let path = event_file(directory);
        fs::remove_file(&path).ignore_not_found()?;
        mkfifoat(CWD, &path, Mode::RUSR | Mode::WUSR).map_err(io::Error::from)?;
        // Open for writing too, so that it never ends.
        let events = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(OFlags::NONBLOCK.bits().cast_signed())
            .open(path)?;
        Ok(Self {
            events,
            unread: Vec::new(),
            groups: BTreeSet::new(),
        })
    }

    pub(crate) fn contains(&self, router_id: u8) -> bool {
        self.groups.contains(&router_id)
    }

    // Reads what keepalived wrote since the last time.
    pub(crate) fn update(&mut self) -> Result<()> {
        match self.events.read_to_end(&mut self.unread) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            read => {
                read?;
            }
        }

        while let Some(end) = self.unread.iter().position(|byte| *byte == b'\n') {
            let line: Vec<u8> = self.unread.drain(..=end).collect();
            self.hear(&String::from_utf8_lossy(&line));
        }
        Ok(())
    }

    fn hear(&mut self, event: &str) {
        let mut words = event.split_whitespace();
        let (Some("INSTANCE"), Some(name), Some(state)) =
            (words.next(), words.next(), words.next())
        else {
            return;
        };
        let Some(router_id) = name
            .trim_matches('"')
            .strip_prefix(GROUP)
            .and_then(|id| id.parse().ok())
        else {
            return;
        };
        if state == "MASTER" {
            self.groups.insert(router_id);
        } else {
            self.groups.remove(&router_id);
        }
    }

    // No keepalived runs.
    pub(crate) fn clear(&mut self) -> Result<()> {
        self.update()?;
        self.groups.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_configuration_has_a_group_for_each_address() -> Result {
        let mut config = Config::new(Path::new("/state/edge-address"));
        for (address, router_id, interval_ms) in
            [("192.168.1.50", 51, 1_000), ("2001:db8:9::50", 52, 250)]
        {
            let floating = Floating {
                router_id,
                interval_ms,
            };
            config.join(address.parse()?, "eth0", &floating);
        }
        assert_eq!(config.to_string(), include_str!("testdata/keepalived.conf"));
        Ok(())
    }

    #[test]
    fn test_a_group_is_held_while_keepalived_says_so() -> Result {
        let directory = tempfile::tempdir()?;
        let mut held = Held::create(directory.path())?;
        held.update()?;
        let mut keepalived = OpenOptions::new()
            .write(true)
            .open(event_file(directory.path()))?;
        keepalived.write_all(b"INSTANCE \"shared_51\" BACKUP 100\nINSTANCE \"shared_51\" MAS")?;
        held.update()?;
        assert!(!held.contains(51));
        keepalived.write_all(b"TER 100\nINSTANCE \"shared_52\" MASTER 100\n")?;
        held.update()?;
        assert!(held.contains(51) && held.contains(52));
        keepalived.write_all(b"INSTANCE \"shared_51\" FAULT 100\n")?;
        held.update()?;
        assert!(!held.contains(51) && held.contains(52));
        held.clear()?;
        assert!(!held.contains(52));
        Ok(())
    }
}
