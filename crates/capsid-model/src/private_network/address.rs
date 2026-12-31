// The addresses of a private network. A service has a number within its
// network, and each of its names an address that follows from it, so nobody has
// to keep them. The upper half has the instances' own, which are unique in the
// cluster.

use std::net::Ipv4Addr;

use capsid_protocol::network::PRIVATE_SERVICES_PREFIX;

use crate::{
    InstanceId,
    error::{Error, Result},
};

const SERVICES: u8 = 0;

const HOLDERS: u8 = 1;

// The numbered names of service 1 are in the block after this one.
const REPLICAS: u8 = 32;

const INSTANCES: u8 = 128;

const LAST_SERVICE: u8 = INSTANCES - REPLICAS - 1;

// All of the upper half but its broadcast address.
const INSTANCE_ADDRESSES: u16 = 32_767;

const fn address(block: u8, host: u8) -> Ipv4Addr {
    let [first, second] = PRIVATE_SERVICES_PREFIX;
    Ipv4Addr::new(first, second, block, host)
}

// What an address of a network leads to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Destination {
    // Any ready backend of the service.
    Service,

    // The backend that holds the claim of the ledger the service's holder name
    // follows.
    Holder,

    // The replica with this ordinal.
    Replica(u16),

    // The one instance that has it.
    Instance,
}

impl Destination {
    // `None` for an address that isn't one of `service`'s, nor an instance's.
    pub fn of(service: Ipv4Addr, to: Ipv4Addr) -> Option<Self> {
        let [_, _, _, number] = service.octets();
        let [first, second, block, host] = to.octets();
        if [first, second] != PRIVATE_SERVICES_PREFIX {
            return None;
        }

        match block {
            SERVICES if host == number => Some(Self::Service),
            HOLDERS if host == number => Some(Self::Holder),
            INSTANCES.. => Some(Self::Instance),
            block if block == REPLICAS + number => Some(Self::Replica(host.into())),
            _ => None,
        }
    }
}

// Whether the address leads to one instance whatever its place in an update: its
// own, or the holder name of a service.
pub fn names_one(address: Ipv4Addr) -> bool {
    let [_, _, block, _] = address.octets();
    matches!(block, HOLDERS | INSTANCES..)
}

// The addresses that the services of a network may have, in order.
pub fn service_addresses() -> impl Iterator<Item = Ipv4Addr> {
    (1..=LAST_SERVICE).map(|number| address(SERVICES, number))
}

pub(crate) fn check_service(service: Ipv4Addr) -> Result<()> {
    if service_addresses().all(|address| address != service) {
        return Err(Error::invalid(format!(
            "a service's address is {} to {}",
            address(SERVICES, 1),
            address(SERVICES, LAST_SERVICE)
        )));
    }
    Ok(())
}

// What `holder.SERVICE` leads to.
pub fn of_holder(service: Ipv4Addr) -> Ipv4Addr {
    let [_, _, _, number] = service.octets();
    address(HOLDERS, number)
}

// What `0.SERVICE` leads to. The name of each replica up to the 256th is at the
// address that ends in its ordinal.
pub fn of_first_replica(service: Ipv4Addr) -> Ipv4Addr {
    let [_, _, _, number] = service.octets();
    address(REPLICAS + number, 0)
}

// The addresses to try for `instance`, all of them, from one that follows from
// its ID, so that the next instance rarely gets that of one just removed.
pub fn of_instance(instance: InstanceId) -> impl Iterator<Item = Ipv4Addr> {
    let [.., high, low] = instance.as_uuid().into_bytes();
    let first = u16::from_be_bytes([high, low]) % INSTANCE_ADDRESSES;
    (0..INSTANCE_ADDRESSES).map(move |step| {
        let [high, low] = ((first + step) % INSTANCE_ADDRESSES).to_be_bytes();
        address(INSTANCES | high, low)
    })
}
