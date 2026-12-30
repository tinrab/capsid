use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
};

// The names of the private services that a sandbox may call.
#[derive(Debug, Default)]
pub struct Zone {
    addresses: BTreeMap<String, Ipv4Addr>,

    ports: BTreeMap<String, Vec<(String, u16)>>,

    // The last labels that belong to the private network, with everything
    // below them.
    own: BTreeSet<String>,
}

pub(crate) enum Found<'a> {
    Addresses(Ipv4Addr),

    Ports(&'a [(String, u16)]),

    Nothing,
}

impl Zone {
    // No name that ends in this label ever leaves the host.
    pub fn own(&mut self, label: &str) {
        self.own.insert(label.to_ascii_lowercase());
    }

    pub fn add_address(&mut self, name: &str, address: Ipv4Addr) {
        self.addresses.insert(name.to_ascii_lowercase(), address);
    }

    // An `SRV` record that says where `name` listens.
    pub fn add_port(&mut self, name: &str, target: &str, port: u16) {
        self.ports
            .entry(name.to_ascii_lowercase())
            .or_default()
            .push((target.to_owned(), port));
    }

    // `None` if the name isn't one of the private network.
    pub(crate) fn find(&self, name: &str) -> Option<Found<'_>> {
        if let Some(address) = self.addresses.get(name) {
            return Some(Found::Addresses(*address));
        }

        if let Some(ports) = self.ports.get(name) {
            return Some(Found::Ports(ports));
        }

        let last = name.rsplit('.').next().unwrap_or(name);
        self.own.contains(last).then_some(Found::Nothing)
    }
}
