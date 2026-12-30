use std::{
    collections::{BTreeMap, VecDeque},
    num::NonZeroU16,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use capsid_core::sync::lock;
use capsid_model::{
    egress::{HostTraffic, MAX_REFUSALS, Refusal, RefusalReason, Traffic},
    time::UnixMillis,
};

use crate::{access::Destination, lease::Seen};

// Those with the least traffic make room for new ones.
const MAX_HOSTS: usize = 256;

// What a sandbox reached, and what it was refused.
#[derive(Default)]
pub(crate) struct Record {
    hosts: Mutex<BTreeMap<Destination, Arc<Counted>>>,

    refusals: Mutex<Refusals>,
}

#[derive(Default)]
struct Refusals {
    last: VecDeque<Refusal>,

    count: u64,
}

#[derive(Default)]
pub(crate) struct Counted {
    connections: AtomicU64,

    requests: AtomicU64,

    bytes: AtomicU64,
}

impl Counted {
    pub(crate) fn connected(&self) {
        self.connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn requested(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn moved(&self, bytes: u64) {
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn traffic(&self) -> Traffic {
        Traffic {
            connections: self.connections.load(Ordering::Relaxed),
            requests: self.requests.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

impl Record {
    pub(crate) fn traffic(&self, to: &Destination) -> Arc<Counted> {
        let mut hosts = lock(&self.hosts);
        if !hosts.contains_key(to) && hosts.len() >= MAX_HOSTS {
            let least = hosts
                .iter()
                .min_by_key(|(_, counted)| counted.bytes.load(Ordering::Relaxed))
                .map(|(host, _)| host.clone());
            if let Some(least) = least {
                hosts.remove(&least);
            }
        }
        Arc::clone(hosts.entry(to.clone()).or_default())
    }

    // A program that tries again takes no second place in the list.
    pub(crate) fn refuse(&self, host: &str, port: Option<NonZeroU16>, reason: RefusalReason) {
        let mut refusals = lock(&self.refusals);
        refusals.count += 1;
        refusals
            .last
            .retain(|last| last.host != host || last.port != port || last.reason != reason);
        if refusals.last.len() >= MAX_REFUSALS {
            refusals.last.pop_front();
        }

        refusals.last.push_back(Refusal {
            at: UnixMillis::now(),
            host: host.to_owned(),
            port,
            reason,
        });
    }

    pub(crate) fn seen(&self) -> Seen {
        let hosts = lock(&self.hosts)
            .iter()
            .map(|(to, counted)| HostTraffic {
                host: to.host.to_string(),
                port: to.port,
                traffic: counted.traffic(),
            })
            .collect();
        let refusals = lock(&self.refusals);
        Seen {
            hosts,
            refusals: refusals.last.iter().cloned().collect(),
            refused: refusals.count,
        }
    }
}
