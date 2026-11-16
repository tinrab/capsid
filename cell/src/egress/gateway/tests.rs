use std::num::NonZeroU64;

use uuid::Uuid;

use super::*;
use crate::domain::PolicyReference;

#[test]
fn test_containers_reach_public_destinations_through_the_gateway() {
    let reference = PolicyReference {
        id: Uuid::from_u128(1),
        revision: NonZeroU64::MIN,
    };
    for (runtime, egress, expected) in [
        (Runtime::Firecracker, EgressPolicy::None, Proxied::Nothing),
        (Runtime::Firecracker, EgressPolicy::Public, Proxied::Nothing),
        (
            Runtime::Firecracker,
            EgressPolicy::Restricted(reference),
            Proxied::Everything,
        ),
        (
            Runtime::Firecracker,
            EgressPolicy::Brokered(reference),
            Proxied::Brokers,
        ),
        (Runtime::Docker, EgressPolicy::None, Proxied::Nothing),
        (Runtime::Docker, EgressPolicy::Public, Proxied::Everything),
        (
            Runtime::Docker,
            EgressPolicy::Restricted(reference),
            Proxied::Everything,
        ),
    ] {
        assert_eq!(proxied(runtime, egress), expected, "{runtime} {egress:?}");
    }
}
