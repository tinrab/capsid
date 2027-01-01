use std::net::{IpAddr, Ipv4Addr};

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::p2p;
use capsid_model::PendingReason;
use capsid_network::protection;
use capsid_placement::reservation::{PUBLISHER_MEMORY_MIB, Reservations};
use capsid_preparation::requests::ImageAdmission;
use capsid_worker::{HostBudget, Share};

// What the controller runs on its own host, beside the host's worker: pulls and
// imports of images, and publishers.
pub struct Admission {
    root: StateRoot,

    budget: HostBudget,

    dns_upstream: Ipv4Addr,

    images: Reservations,

    // `None` holds every admission on this host back until it can be read again.
    publication_memory_mib: Option<u64>,
}

impl Admission {
    pub fn new(root: StateRoot, budget: HostBudget, dns_upstream: Ipv4Addr) -> Self {
        Self {
            root,
            budget,
            dns_upstream,
            images: Reservations::default(),
            publication_memory_mib: Some(0),
        }
    }

    fn held(&self) -> Option<Reservations> {
        Some(
            self.images
                + Reservations {
                    memory_mib: self.publication_memory_mib?,
                    ..Reservations::default()
                },
        )
    }

    fn publish(&self) {
        self.budget.set(Share::Controller, self.held());
    }

    pub fn reserve_publications(&mut self, memory_mib: Option<u64>) {
        self.publication_memory_mib = memory_mib;
        self.publish();
    }

    fn admit(&self, needed: Reservations) -> Result<()> {
        let held = self
            .held()
            .ok_or_else(|| Error::from(PendingReason::ReservationsUnavailable))?;
        self.budget.admit(Share::Controller, held, needed)
    }

    pub fn admit_publication(&self) -> Result<()> {
        self.admit(Reservations {
            memory_mib: PUBLISHER_MEMORY_MIB,
            ..Reservations::default()
        })
    }

    pub fn configure_peer_profile(&mut self, config: &capsid_p2p::Config) -> Result<()> {
        let config = p2p::normalize_peer_profile(config)?;
        let protected = config.ip_addresses().into_iter().filter_map(|ip| match ip {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(_) => None,
        });
        protection::publish(&self.root, protected, Some(self.dns_upstream))?;
        let reservation = config.memory_reservation()?;
        let extra = reservation
            .memory_mib
            .saturating_sub(self.budget.peer_network().map_or(0, |old| old.memory_mib));
        self.admit(Reservations {
            memory_mib: extra,
            ..Reservations::default()
        })?;
        let previous = self.budget.reserve_peer_network(Some(reservation))?;
        self.publish();
        if let Err(error) = p2p::install_peer_profile(&self.root, &config) {
            self.budget.reserve_peer_network(previous)?;
            return Err(error);
        }
        Ok(())
    }
}

impl ImageAdmission for Admission {
    fn hold_images(&mut self, reservations: Reservations) {
        self.images = reservations;
        self.publish();
    }

    fn image_wait(&self, needed: Reservations) -> Result<Option<PendingReason>> {
        match self.admit(needed) {
            Ok(()) => Ok(None),
            Err(error) => match error.pending() {
                Some(reason) => Ok(Some(reason)),
                None => Err(error),
            },
        }
    }
}
