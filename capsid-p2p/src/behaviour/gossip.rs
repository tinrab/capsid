use std::{
    collections::{BTreeSet, HashSet},
    io,
    sync::Mutex,
};

use capsid_core::sync;
use libp2p::{
    PeerId,
    gossipsub::{DataTransform, IdentTopic, Message, RawMessage, TopicHash},
};

use crate::{Config, Error, traffic::Rate};

pub(crate) struct Admission {
    peers: BTreeSet<PeerId>,

    topics: HashSet<TopicHash>,

    maximum_bytes: usize,

    per_second: u32,

    rate: Mutex<Rate>,
}

impl Admission {
    pub(crate) fn new(config: &Config) -> Self {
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
                .map(|topic| IdentTopic::new(config.topic(topic)).hash())
                .collect(),
            maximum_bytes: config.limits.gossip_bytes,
            per_second: config.limits.gossip_per_second,
            rate: Mutex::default(),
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
            return Err(Error::GossipRejected.into_io());
        }

        if !sync::lock(&self.rate).accept(self.per_second) {
            return Err(Error::GossipRateExhausted.into_io());
        }

        Ok(Message {
            source: message.source,
            data: message.data,
            sequence_number: message.sequence_number,
            topic: message.topic,
        })
    }

    fn outbound_transform(&self, topic: &TopicHash, data: Vec<u8>) -> io::Result<Vec<u8>> {
        if !self.topics.contains(topic) || data.len() > self.maximum_bytes {
            return Err(Error::invalid("gossip publication rejected").into_io());
        }
        Ok(data)
    }
}
