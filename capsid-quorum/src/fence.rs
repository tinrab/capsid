// How a request's generation compares with the replica's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fence {
    Accepted,

    // The replica accepted, or is routed at, a newer generation.
    Refused { generation: u64 },

    // The worker's routes are older than the generation, so it can't tell
    // yet whether the sender may use it.
    Stale { generation: u64 },
}

// Checks a request's generation against the newest one the replica `accepted`
// and the one its worker's routes name. An older one is refused, so a writer
// that lost the replicas can't write after its successor claimed them. The
// replica stores a generation it accepts before it does what was asked.
pub fn fence(accepted: u64, routed: u64, generation: u64) -> Fence {
    if generation < accepted || generation < routed {
        Fence::Refused {
            generation: accepted.max(routed),
        }
    } else if generation > routed {
        Fence::Stale { generation: routed }
    } else {
        Fence::Accepted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_the_routed_generation_is_accepted_and_never_an_older_one() {
        assert_eq!(fence(1, 2, 2), Fence::Accepted);
        assert_eq!(fence(2, 2, 2), Fence::Accepted);
        assert_eq!(fence(1, 2, 1), Fence::Refused { generation: 2 });
        assert_eq!(fence(3, 2, 2), Fence::Refused { generation: 3 });
        assert_eq!(fence(1, 2, 3), Fence::Stale { generation: 2 });
    }
}
