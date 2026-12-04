use capsid_model::EgressPolicy;
use capsid_protocol::boot::Network;

use super::guest_network;

#[test]
fn test_egress_takes_the_default_route_and_private_services_alone_take_their_range() {
    assert_eq!(guest_network(EgressPolicy::None, false), Network::Isolated);
    assert_eq!(guest_network(EgressPolicy::None, true), Network::Private);
    assert_eq!(guest_network(EgressPolicy::Public, false), Network::Egress);
    assert_eq!(guest_network(EgressPolicy::Public, true), Network::Egress);
}
