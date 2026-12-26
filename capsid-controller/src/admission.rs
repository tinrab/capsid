use std::net::{IpAddr, Ipv4Addr};

use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_membership::p2p;
use capsid_model::PendingReason;
use capsid_network::protection;
use capsid_placement::reservation::{PUBLISHER_MEMORY_MIB, Reservations, Room};
use capsid_preparation::pull::{ACQUISITION_RESERVATION, AcquisitionAdmission};
use capsid_worker::{HostBudget, Share, UploadAllocation};

// What the controller runs on its own host, beside the host's worker: image
// builds, registry pulls, and publishers.
pub struct Admission {
    root: StateRoot,

    budget: HostBudget,

    dns_upstream: Ipv4Addr,

    images: Option<Reservations>,

    acquisitions: Reservations,

    publication_memory_mib: u64,
}

impl Admission {
    pub fn new(root: StateRoot, budget: HostBudget, dns_upstream: Ipv4Addr) -> Self {
        Self {
            root,
            budget,
            dns_upstream,
            images: Some(Reservations::default()),
            acquisitions: Reservations::default(),
            publication_memory_mib: 0,
        }
    }

    fn held(&self) -> Option<Reservations> {
        Some(
            self.images?
                + self.acquisitions
                + Reservations {
                    memory_mib: self.publication_memory_mib,
                    ..Reservations::default()
                },
        )
    }

    fn publish(&self) {
        self.budget.set(Share::Controller, self.held());
    }

    // `None` holds every admission on this host back until the builds can be
    // read again.
    pub fn reserve_images(&mut self, reservations: Option<Reservations>) {
        self.images = reservations;
        self.publish();
    }

    pub fn reserve_publications(&mut self, memory_mib: u64) {
        self.publication_memory_mib = memory_mib;
        self.publish();
    }

    pub fn room(&self) -> Result<Room> {
        self.budget.room()
    }

    // What this host holds besides the image builds.
    pub fn beside_images(&self) -> Option<Reservations> {
        Some(
            self.budget.beside(Share::Controller)?
                + self.acquisitions
                + Reservations {
                    memory_mib: self.publication_memory_mib,
                    ..Reservations::default()
                },
        )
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

    pub fn reserve_upload(&self, bytes: u64) -> Result<UploadAllocation> {
        self.budget.reserve_upload(bytes)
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

impl AcquisitionAdmission for Admission {
    fn reserve_acquisitions(&mut self, reservations: Reservations) {
        self.acquisitions = reservations;
        self.publish();
    }

    fn acquisition_wait(&self) -> Result<Option<PendingReason>> {
        match self.admit(ACQUISITION_RESERVATION) {
            Ok(()) => Ok(None),
            Err(error) => match error.pending() {
                Some(reason) => Ok(Some(reason)),
                None => Err(error),
            },
        }
    }
}
