mod gossip;
pub(crate) mod streams;

use std::{collections::HashSet, sync::Arc, time::Duration};

use libp2p::{
    Swarm, SwarmBuilder, allow_block_list, connection_limits, gossipsub, identify, noise, ping,
    relay,
    swarm::{NetworkBehaviour, behaviour::toggle::Toggle},
    tcp,
};
use sha2::{Digest, Sha256};

use crate::{
    Identity, Result,
    config::Validated,
    memory::{GOSSIP_CONTROL_BYTES, INTERNAL_STREAMS},
    muxer::Config,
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

    use super::*;

    #[derive(NetworkBehaviour)]
    pub(crate) struct Behaviour {
        pub allow: allow_block_list::Behaviour<allow_block_list::AllowedPeers>,
        pub limits: connection_limits::Behaviour,
        pub application_limits: Toggle<connection_limits::Behaviour>,
        pub streams: streams::Behaviour,
        pub ping: ping::Behaviour,
        pub identify: identify::Behaviour,
        pub gossip: Toggle<Gossip>,
        pub relay_client: relay::client::Behaviour,
        pub relay_server: Toggle<relay::Behaviour>,
    }
}

pub(crate) fn build(
    identity: Identity,
    validated: &Validated,
    cancelled: tokio_util::sync::CancellationToken,
    relay_budget: Option<Arc<Budget>>,
) -> Result<Swarm<Behaviour>> {
    let config = &validated.config;
    let maximum_streams = config.limits.streams + config.limits.management_streams;
    let yamux_config = || Config::new(&config.limits, relay_budget.clone());
    let mut swarm = SwarmBuilder::with_existing_identity(identity.key)
        .with_tokio()
        .with_tcp(
            tcp::Config::default().nodelay(true),
            noise::Config::new,
            yamux_config,
        )
        .map_err(std::io::Error::other)?
        .with_relay_client(noise::Config::new, yamux_config)
        .map_err(std::io::Error::other)?
        .with_behaviour(|key, relay_client| {
            let network = config.network.clone();
            let mut gossip_config = gossipsub::ConfigBuilder::default();
            gossip_config
                .protocol_id_prefix(format!("/cell/application/{network}/gossip/1"))
                .validation_mode(gossipsub::ValidationMode::Strict)
                .validate_messages()
                .max_transmit_size(config.limits.gossip_bytes + 1024)
                .max_control_message_size(GOSSIP_CONTROL_BYTES)
                .max_publish_messages(config.limits.gossip_per_second as usize)
                .connection_handler_queue_len(config.limits.commands)
                .max_control_messages_sent(config.limits.events)
                .max_ihave_messages_heartbeat(config.limits.gossip_per_second as usize)
                .duplicate_cache_time(Duration::from_secs(30))
                .heartbeat_interval(Duration::from_secs(1))
                .message_id_fn(move |message| {
                    let mut digest = Sha256::new();
                    digest.update(b"cell-gossip-v1\0");
                    digest.update(network.as_bytes());
                    digest.update([0]);
                    digest.update(message.topic.as_str().as_bytes());
                    digest.update([0]);
                    if let Some(source) = message.source {
                        digest.update(source.to_bytes());
                    }

                    digest.update([0]);
                    // Forwarded copies share an ID. An intentional new publication
                    // has a fresh signed sequence, even when it announces the same object.
                    if let Some(sequence) = message.sequence_number {
                        digest.update(sequence.to_be_bytes());
                    }

                    digest.update([0]);
                    digest.update(&message.data);
                    gossipsub::MessageId::from(digest.finalize().to_vec())
                });
            let filter = SubscriptionFilter {
                filter: gossipsub::WhitelistSubscriptionFilter(HashSet::from_iter(
                    config
                        .topics
                        .iter()
                        .map(|name| gossipsub::IdentTopic::new(config.topic(name)).hash()),
                )),
                max_subscribed_topics: config.topics.len(),
                max_subscriptions_per_request: 16,
            };
            let mut gossip = Gossip::new_with_subscription_filter_and_transform(
                gossipsub::MessageAuthenticity::Signed(key.clone()),
                gossip_config.build().map_err(std::io::Error::other)?,
                filter,
                gossip::Admission::new(config),
            )
            .map_err(std::io::Error::other)?;
            let mut allow = allow_block_list::Behaviour::default();
            for peer in &config.peers {
                allow.allow_peer(peer.id);
                if peer.gossip {
                    gossip.add_explicit_peer(&peer.id);
                }
            }

            let maximum = config.limits.connections;
            let limits = connection_limits::ConnectionLimits::default()
                .with_max_established(Some(maximum))
                .with_max_established_per_peer(Some(2))
                .with_max_pending_incoming(Some(maximum))
                .with_max_pending_outgoing(Some(maximum));
            let application_limits = config
                .management
                .as_ref()
                .filter(|_| config.has_priority())
                .map(|management| {
                    let reserved = (config.limits.management_reserved as u32).min(maximum);
                    let mut limits = connection_limits::Behaviour::new(
                        connection_limits::ConnectionLimits::default()
                            .with_max_established(Some(maximum - reserved))
                            .with_max_pending_outgoing(Some(maximum - reserved)),
                    );
                    for peer in &config.peers {
                        if !peer.protocols.is_disjoint(&management.priority_protocols) {
                            limits.bypass_peer_id(&peer.id);
                            for address in &peer.addresses {
                                for part in address.iter() {
                                    if let libp2p::multiaddr::Protocol::P2p(id) = part {
                                        limits.bypass_peer_id(&id);
                                    }
                                }
                            }
                        }
                    }

                    for address in &config.relays {
                        if let Some(libp2p::multiaddr::Protocol::P2p(id)) = address.iter().last() {
                            limits.bypass_peer_id(&id);
                        }
                    }
                    limits
                });
            let relay_server = config.relay_server.as_ref().map(|limits| {
                relay::Behaviour::new(
                    key.public().to_peer_id(),
                    relay::Config {
                        max_reservations: limits.reservations,
                        max_reservations_per_peer: 1,
                        reservation_duration: Duration::from_secs(limits.reservation_seconds),
                        max_circuits: limits.circuits,
                        max_circuits_per_peer: limits.circuits.min(4),
                        max_circuit_duration: Duration::from_secs(limits.circuit_seconds),
                        max_circuit_bytes: limits.circuit_bytes,
                        ..relay::Config::default()
                    },
                )
            });
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Behaviour {
                allow,
                limits: connection_limits::Behaviour::new(limits),
                application_limits: application_limits.into(),
                streams: streams::Behaviour::new(
                    validated.protocols.values().cloned().collect(),
                    maximum_streams,
                    cancelled,
                ),
                ping: ping::Behaviour::new(
                    ping::Config::new().with_timeout(Duration::from_secs(10)),
                ),
                identify: identify::Behaviour::new(
                    identify::Config::new(
                        format!("/cell/{}/identify/1", config.network),
                        key.public(),
                    )
                    .with_agent_version(format!("cell-p2p/{}", crate::VERSION))
                    .with_cache_size(0),
                ),
                gossip: (!config.topics.is_empty()).then_some(gossip).into(),
                relay_client,
                relay_server: relay_server.into(),
            })
        })
        .map_err(std::io::Error::other)?
        .with_swarm_config(|config| {
            config
                .with_idle_connection_timeout(Duration::from_secs(60))
                .with_max_negotiating_inbound_streams(maximum_streams + INTERNAL_STREAMS)
                .with_per_connection_event_buffer_size(8)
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
