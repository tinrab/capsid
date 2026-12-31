use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
};

// The names of the private services that a sandbox may call.
#[derive(Debug, Default)]
pub struct Zone {
    addresses: BTreeMap<String, Ipv4Addr>,

    // `N.NAME` for every N of one byte, at an address that ends in it.
    numbered: BTreeMap<String, [u8; 3]>,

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

    // `N.NAME` for each N from 0 to 255, `first` being the address of `0.NAME`.
    pub fn add_numbered(&mut self, name: &str, first: Ipv4Addr) {
        let [a, b, c, _] = first.octets();
        self.numbered.insert(name.to_ascii_lowercase(), [a, b, c]);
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

        if let Some(address) = self.numbered(name) {
            return Some(Found::Addresses(address));
        }

        if let Some(ports) = self.ports.get(name) {
            return Some(Found::Ports(ports));
        }

        let last = name.rsplit('.').next().unwrap_or(name);
        self.own.contains(last).then_some(Found::Nothing)
    }

    fn numbered(&self, name: &str) -> Option<Ipv4Addr> {
        let (number, name) = name.split_once('.')?;
        let [a, b, c] = *self.numbered.get(name)?;
        let last: u8 = number.parse().ok()?;
        // `01.NAME` and `+1.NAME` name nothing.
        (last.to_string() == number).then(|| Ipv4Addr::new(a, b, c, last))
    }
}
