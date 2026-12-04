use std::{
    collections::BTreeSet,
    io,
    net::Ipv4Addr,
    os::{
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener},
    },
};

use capsid_error::{Error, Result};
use capsid_model::AttemptId;
use ipnet::Ipv4Net;

use super::command::{self, Namespace, Route};

pub(crate) const SLOTS: u16 = 16384;

const LEASE_NETWORK: Ipv4Addr = Ipv4Addr::new(100, 127, 0, 0);
const SUBNET_PREFIX: u8 = 30;
const LEASE_SET: &str = "lease4";
const PROTECTED_SET: &str = "protected4";
const TABLE_PREFIX: &str = "capsid_";

pub(crate) fn address(slot: u16, suffix: u8) -> Ipv4Addr {
    let offset = u32::from(slot) * 4 + u32::from(suffix);
    Ipv4Addr::from(u32::from(LEASE_NETWORK) + offset)
}

// A /30 in 100.127.0.0/16, held by an abstract socket for as long as the
// supervisor lives.
pub(crate) struct Slot {
    pub number: u16,
    pub reservation: UnixListener,
}

// Starts at a slot derived from the attempt and takes the first free one.
// With an uplink, the slot's subnet must not overlap a node route or a table
// that another lease still pins.
pub(crate) fn reserve(attempt: AttemptId, uplink: bool) -> Result<Slot> {
    let occupied = if uplink {
        occupied_subnets()?
    } else {
        Vec::new()
    };
    let id = attempt.to_string();
    let first = u16::from_be_bytes([id.as_bytes()[0], id.as_bytes()[1]]) % SLOTS;
    for offset in 0..SLOTS {
        let number = first.wrapping_add(offset) % SLOTS;
        let subnet = Ipv4Net::new(address(number, 0), SUBNET_PREFIX)
            .map_err(|error| Error::internal("invalid lease subnet").with_source(error))?;
        if overlaps(&occupied, subnet) {
            continue;
        }

        let name = format!("capsid-egress-slot-{number}");
        let socket = SocketAddr::from_abstract_name(name.as_bytes())?;
        let reservation = match UnixListener::bind_addr(&socket) {
            Ok(reservation) => reservation,
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
            Err(error) => return Err(error.into()),
        };
        // Recheck while holding the slot. A former owner may have died and
        // left its table after the first observation.
        if uplink && overlaps(&occupied_subnets()?, subnet) {
            continue;
        }
        return Ok(Slot {
            number,
            reservation,
        });
    }
    Err(Error::busy(
        "no free non-overlapping egress /30 subnet in 100.127.0.0/16",
    ))
}

fn overlaps(occupied: &[Ipv4Net], subnet: Ipv4Net) -> bool {
    occupied
        .iter()
        .any(|net| net.contains(&subnet.network()) || subnet.contains(&net.network()))
}

fn occupied_subnets() -> Result<Vec<Ipv4Net>> {
    let routes: Vec<Route> =
        command::ip_json(Namespace::Current, &["route", "show", "table", "all"])?;
    let mut occupied: Vec<Ipv4Net> = routes
        .iter()
        .filter_map(|route| {
            let destination = route.dst.as_deref()?;
            destination
                .parse()
                .ok()
                .or_else(|| destination.parse::<Ipv4Addr>().ok().map(Ipv4Net::from))
        })
        .collect();
    // Node tables outlive a dead namespace and pin its source address until
    // collection removes NAT state. Prefer the exact lease set on new tables.
    let ruleset = command::nft_list(Namespace::Current, &["sets"])?;
    let sets: Vec<_> = ruleset
        .sets()
        .filter(|set| set.table.starts_with(TABLE_PREFIX))
        .collect();
    let exact: BTreeSet<&str> = sets
        .iter()
        .filter(|set| set.name == LEASE_SET)
        .map(|set| set.table.as_str())
        .collect();
    for set in sets {
        let pinned = set.name == LEASE_SET
            || set.name == PROTECTED_SET && !exact.contains(set.table.as_str());
        if pinned {
            occupied.extend(set.addresses().map(Ipv4Net::from));
        }
    }
    Ok(occupied)
}
