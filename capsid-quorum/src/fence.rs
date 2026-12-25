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
