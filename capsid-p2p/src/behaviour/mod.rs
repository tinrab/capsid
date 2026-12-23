mod gossip;
pub(crate) mod streams;

use std::{collections::HashSet, sync::Arc, time::Duration};

use libp2p::{
    Swarm, SwarmBuilder, allow_block_list, connection_limits, gossipsub, identify,
    identity::Keypair,
    multiaddr::Protocol,
    noise, ping, relay,
    swarm::{NetworkBehaviour, behaviour::toggle::Toggle},
    tcp,
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{
    Config, Error, Identity, Result, VERSION,
    config::Validated,
    conversion::{to_u32, to_usize},
    memory::{GOSSIP_CONTROL_BYTES, INTERNAL_STREAMS},
    muxer::Config as MuxerConfig,
    relay::Budget,
};

type SubscriptionFilter =
    gossipsub::MaxCountSubscriptionFilter<gossipsub::WhitelistSubscriptionFilter>;

type Gossip = gossipsub::Behaviour<gossip::Admission, SubscriptionFilter>;

pub(crate) use self::derived::{Behaviour, BehaviourEvent};

mod derived {
    #![expect(
        unreachable_code,
        reason = "the derive forwards events from behaviours whose event type is uninhabited"
    )]

    use super::{
        Gossip, NetworkBehaviour, Toggle, allow_block_list, connection_limits, identify, ping,
        relay::{self, client},
        streams,
    };

    #[derive(NetworkBehaviour)]
    pub(crate) struct Behaviour {
        pub allow: allow_block_list::Behaviour<allow_block_list::AllowedPeers>,

        pub limits: connection_limits::Behaviour,

        pub application_limits: Toggle<connection_limits::Behaviour>,

        pub streams: streams::Behaviour,

        pub ping: ping::Behaviour,

        pub identify: identify::Behaviour,

        pub gossip: Toggle<Gossip>,

        pub relay_client: client::Behaviour,

        pub relay_server: Toggle<relay::Behaviour>,
    }
}

const PING_TIMEOUT: Duration = Duration::from_secs(10);

const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

const GOSSIP_DUPLICATE_TTL: Duration = Duration::from_secs(30);

const GOSSIP_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(1);

const GOSSIP_ENVELOPE_BYTES: usize = 1024;

const MAX_SUBSCRIPTIONS_PER_REQUEST: usize = 16;

const MAX_CONNECTIONS_PER_PEER: u32 = 2;

const MAX_CIRCUITS_PER_PEER: usize = 4;

const EVENT_BUFFER: usize = 8;

pub(crate) fn build(
    identity: Identity,
    validated: &Validated,
    cancelled: CancellationToken,
    relay_budget: Option<Arc<Budget>>,
) -> Result<Swarm<Behaviour>> {
    let config = &validated.config;
    let maximum_streams = config.limits.streams + config.limits.management_streams;
    let yamux_config = || MuxerConfig::new(&config.limits, relay_budget.clone());
    let gossip = gossip_behaviour(config, &identity.key)?;
    let application_limits = application_limits(config)?;
    let Ok(builder) = SwarmBuilder::with_existing_identity(identity.key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux_config,
        )?
        .with_relay_client(noise::Config::new, yamux_config)?
        .with_behaviour(|key, relay_client| Behaviour {
            allow: allow_list(config),
            limits: connection_limits::Behaviour::new(established_limits(config)),
            application_limits: application_limits.into(),
            streams: streams::Behaviour::new(
                validated.protocols.values().cloned().collect(),
                maximum_streams,
                cancelled,
            ),
            ping: ping::Behaviour::new(ping::Config::new().with_timeout(PING_TIMEOUT)),
            identify: identify::Behaviour::new(
                identify::Config::new(
                    format!("/capsid/{}/identify/1", config.network),
                    key.public(),
                )
                .with_agent_version(format!("capsid-p2p/{VERSION}"))
                .with_cache_size(0),
            ),
            gossip: gossip.into(),
            relay_client,
            relay_server: relay_server(config, key).into(),
        });
    let mut swarm = builder
        .with_swarm_config(|swarm| {
            swarm
                .with_idle_connection_timeout(IDLE_TIMEOUT)
                .with_max_negotiating_inbound_streams(maximum_streams + INTERNAL_STREAMS)
                .with_per_connection_event_buffer_size(EVENT_BUFFER)
        })
        .build();
    for peer in &config.peers {
        for address in &peer.addresses {
            swarm.add_peer_address(peer.id, address.clone());
        }
    }

    for address in &config.advertise {
        swarm.add_external_address(address.clone());
    }
    Ok(swarm)
}

fn allow_list(config: &Config) -> allow_block_list::Behaviour<allow_block_list::AllowedPeers> {
    let mut allow = allow_block_list::Behaviour::default();
    for peer in &config.peers {
        allow.allow_peer(peer.id);
    }
    allow
}

fn gossip_behaviour(config: &Config, key: &Keypair) -> Result<Option<Gossip>> {
    if config.topics.is_empty() {
        return Ok(None);
    }

    let limits = &config.limits;
    let network = config.network.clone();
    let gossip_per_second = to_usize(limits.gossip_per_second, "limits.gossip_per_second")?;
    let settings = gossipsub::ConfigBuilder::default()
        .protocol_id_prefix(format!("/capsid/application/{network}/gossip/1"))
        .validation_mode(gossipsub::ValidationMode::Strict)
        .validate_messages()
        .max_transmit_size(limits.gossip_bytes + GOSSIP_ENVELOPE_BYTES)
        .max_control_message_size(GOSSIP_CONTROL_BYTES)
        .max_publish_messages(gossip_per_second)
        .connection_handler_queue_len(limits.commands)
        .max_control_messages_sent(limits.events)
        .max_ihave_messages_heartbeat(gossip_per_second)
        .duplicate_cache_time(GOSSIP_DUPLICATE_TTL)
        .heartbeat_interval(GOSSIP_HEARTBEAT_INTERVAL)
        .message_id_fn(move |message| message_id(&network, message))
        .build()?;
    let filter = SubscriptionFilter {
        filter: gossipsub::WhitelistSubscriptionFilter(HashSet::from_iter(
            config
                .topics
                .iter()
                .map(|name| gossipsub::IdentTopic::new(config.topic(name)).hash()),
        )),
        max_subscribed_topics: config.topics.len(),
        max_subscriptions_per_request: MAX_SUBSCRIPTIONS_PER_REQUEST,
    };
    let mut gossip = Gossip::new_with_subscription_filter_and_transform(
        gossipsub::MessageAuthenticity::Signed(key.clone()),
        settings,
        filter,
        gossip::Admission::new(config),
    )
    .map_err(Error::invalid)?;
    for peer in config.peers.iter().filter(|peer| peer.gossip) {
        gossip.add_explicit_peer(&peer.id);
    }
    Ok(Some(gossip))
}

fn message_id(network: &str, message: &gossipsub::Message) -> gossipsub::MessageId {
    let mut digest = Sha256::new();
    digest.update(b"capsid-gossip-v1\0");
    digest.update(network.as_bytes());
    digest.update([0]);
    digest.update(message.topic.as_str().as_bytes());
    digest.update([0]);
    if let Some(source) = message.source {
        digest.update(source.to_bytes());
    }

    digest.update([0]);
    // Forwarded copies share an ID. An intentional new publication has a fresh
    // signed sequence, even when it announces the same object.
    if let Some(sequence) = message.sequence_number {
        digest.update(sequence.to_be_bytes());
    }

    digest.update([0]);
    digest.update(&message.data);
    gossipsub::MessageId::from(digest.finalize().to_vec())
}

fn established_limits(config: &Config) -> connection_limits::ConnectionLimits {
    let maximum = config.limits.connections;
    connection_limits::ConnectionLimits::default()
        .with_max_established(Some(maximum))
        .with_max_established_per_peer(Some(MAX_CONNECTIONS_PER_PEER))
        .with_max_pending_incoming(Some(maximum))
        .with_max_pending_outgoing(Some(maximum))
}

fn application_limits(config: &Config) -> Result<Option<connection_limits::Behaviour>> {
    let Some(management) = config.management.as_ref().filter(|_| config.has_priority()) else {
        return Ok(None);
    };
    let maximum = config.limits.connections;
    let reserved = to_u32(
        config.limits.management_reserved,
        "limits.management_reserved",
    )?
    .min(maximum);
    let mut limits = connection_limits::Behaviour::new(
        connection_limits::ConnectionLimits::default()
            .with_max_established(Some(maximum - reserved))
            .with_max_pending_outgoing(Some(maximum - reserved)),
    );
    let control_peers = config
        .peers
        .iter()
        .filter(|peer| !peer.protocols.is_disjoint(&management.priority_protocols));
    for peer in control_peers {
        limits.bypass_peer_id(&peer.id);
        for address in &peer.addresses {
            for part in address {
                if let Protocol::P2p(id) = part {
                    limits.bypass_peer_id(&id);
                }
            }
        }
    }

    for address in &config.relays {
        if let Some(Protocol::P2p(id)) = address.iter().last() {
            limits.bypass_peer_id(&id);
        }
    }
    Ok(Some(limits))
}

fn relay_server(config: &Config, key: &Keypair) -> Option<relay::Behaviour> {
    let limits = config.relay_server.as_ref()?;
    let settings = relay::Config {
        max_reservations: limits.reservations,
        max_reservations_per_peer: 1,
        reservation_duration: limits.reservation_lifetime(),
        max_circuits: limits.circuits,
        max_circuits_per_peer: limits.circuits.min(MAX_CIRCUITS_PER_PEER),
        max_circuit_duration: limits.circuit_lifetime(),
        max_circuit_bytes: limits.circuit_bytes,
        ..relay::Config::default()
    };
    Some(relay::Behaviour::new(key.public().to_peer_id(), settings))
}
