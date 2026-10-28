use std::collections::{BTreeSet, HashSet};
use std::io;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use libp2p::{
    PeerId,
    gossipsub::{DataTransform, Message, RawMessage, TopicHash},
};

/// Reject before Gossipsub inserts payloads and identifiers into its time-based caches.
/// A post-cache application validation limit alone cannot bound flood memory.
pub(crate) struct Admission {
    peers: BTreeSet<PeerId>,
    topics: HashSet<TopicHash>,
    maximum_bytes: usize,
    per_second: u32,
    rate: Mutex<Rate>,
}

struct Rate {
    start: Instant,
    count: u32,
}

impl Admission {
    pub(super) fn new(config: &crate::Config) -> Self {
        Self {
            peers: config
                .peers
                .iter()
                .filter(|peer| peer.gossip)
                .map(|peer| peer.id)
                .collect(),
            topics: config
                .topics
                .iter()
                .map(|topic| libp2p::gossipsub::IdentTopic::new(config.topic(topic)).hash())
                .collect(),
            maximum_bytes: config.limits.gossip_bytes,
            per_second: config.limits.gossip_per_second,
            rate: Mutex::new(Rate {
                start: Instant::now(),
                count: 0,
            }),
        }
    }
}

impl DataTransform for Admission {
    fn inbound_transform(&self, message: RawMessage) -> io::Result<Message> {
        if !message
            .source
            .is_some_and(|source| self.peers.contains(&source))
            || !self.topics.contains(&message.topic)
            || message.data.len() > self.maximum_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "gossip admission rejected",
            ));
        }
        let mut rate = self
            .rate
            .lock()
            .map_err(|_| io::Error::other("gossip admission unavailable"))?;
        if rate.start.elapsed() >= Duration::from_secs(1) {
            rate.start = Instant::now();
            rate.count = 0;
        }
        if rate.count >= self.per_second {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "gossip admission rate exhausted",
            ));
        }
        rate.count += 1;
        Ok(Message {
            source: message.source,
            data: message.data,
            sequence_number: message.sequence_number,
            topic: message.topic,
        })
    }

    fn outbound_transform(&self, topic: &TopicHash, data: Vec<u8>) -> io::Result<Vec<u8>> {
        if !self.topics.contains(topic) || data.len() > self.maximum_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "gossip publication rejected",
            ));
        }
        Ok(data)
    }
}
