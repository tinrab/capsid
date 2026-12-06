use std::num::NonZeroU64;

use capsid_model::PolicyReference;
use uuid::Uuid;

use super::*;

#[test]
fn test_only_restricted_and_brokered_egress_go_through_the_gateway() {
    let reference = PolicyReference {
        id: Uuid::from_u128(1),
        revision: NonZeroU64::MIN,
    };
    for (egress, expected) in [
        (EgressPolicy::None, Proxied::Nothing),
        (EgressPolicy::Public, Proxied::Nothing),
        (EgressPolicy::Restricted(reference), Proxied::Everything),
        (EgressPolicy::Brokered(reference), Proxied::Brokers),
    ] {
        assert_eq!(proxied(egress), expected, "{egress:?}");
    }
}
