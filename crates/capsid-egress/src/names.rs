use std::{collections::HashMap, net::Ipv4Addr};

use capsid_model::egress::host::Hostname;
use capsid_protocol::{ContentDigest, network::NAMES_PREFIX};

// Addresses that end in `.0.0` and `.255.255` look like a network's own.
const FIRST: u16 = 1;

const LAST: u16 = u16::MAX - 1;

// The address that stands for each name in a sandbox. It comes from a hash of
// the name, so that a program that remembers it finds the same host after a
// restore, a fork, or a move. A name keeps its address as long as the helper
// lives: another one that took it would get what a program sends to the first.
#[derive(Default)]
pub(crate) struct Names {
    numbers: HashMap<Hostname, u16>,

    names: HashMap<u16, Hostname>,
}

fn number(name: &Hostname) -> u16 {
    let digest = ContentDigest::of(name.as_str().as_bytes()).to_bytes();
    u16::from_be_bytes([digest[0], digest[1]]).clamp(FIRST, LAST)
}

fn address(number: u16) -> Ipv4Addr {
    let [third, fourth] = number.to_be_bytes();
    let [first, second] = NAMES_PREFIX;
    Ipv4Addr::new(first, second, third, fourth)
}

impl Names {
    // `None` once every address stands for another name.
    pub(crate) fn address_of(&mut self, name: &Hostname) -> Option<Ipv4Addr> {
        if let Some(known) = self.numbers.get(name) {
            return Some(address(*known));
        }

        let start = number(name);
        let free = (start..=LAST)
            .chain(FIRST..start)
            .find(|number| !self.names.contains_key(number))?;
        self.numbers.insert(name.clone(), free);
        self.names.insert(free, name.clone());
        Some(address(free))
    }

    pub(crate) fn name_at(&self, address: Ipv4Addr) -> Option<&Hostname> {
        let [first, second, third, fourth] = address.octets();
        if [first, second] != NAMES_PREFIX {
            return None;
        }
        self.names.get(&u16::from_be_bytes([third, fourth]))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_every_name_keeps_an_address_that_leads_to_no_other() -> Result {
        let mut names = Names::default();
        let mut seen = HashSet::new();
        // Enough of them that some hashes are the same.
        for index in 0..5_000 {
            let name = Hostname::create(format!("host-{index}.example.com"))?;
            let address = names.address_of(&name).ok_or("no address is left")?;
            assert!(seen.insert(address), "{address} stands for two names");
            assert_eq!(names.name_at(address), Some(&name));
            assert_eq!(names.address_of(&name), Some(address));
        }

        let name = Hostname::create("host-0.example.com")?;
        assert_eq!(
            names.address_of(&name),
            Names::default().address_of(&name),
            "the first name of a new table has the same address"
        );
        Ok(())
    }
}
