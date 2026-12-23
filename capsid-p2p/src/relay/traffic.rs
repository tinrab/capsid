use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use capsid_core::{len_u64, sync};
use tokio::time::Instant;

use crate::{
    Error, Result,
    traffic::{IO_CHUNK, QUANTUM_INTERVAL, grant, quantum_bytes},
};

// A completed write cannot reserve a share forever while its owner waits for
// application data, so a direction stays live this long across refill
// wakeups.
const DEMAND_GRACE: Duration = QUANTUM_INTERVAL.saturating_mul(4);

pub(crate) struct Traffic {
    capacity: u64,

    state: Mutex<State>,
}

struct State {
    next_id: u64,

    next: Instant,

    remaining: u64,

    turn: u64,

    directions: BTreeMap<u64, Demand>,
}

struct Demand {
    active: bool,

    seen: Instant,

    used: u64,
}

impl Demand {
    fn is_live(&self, now: Instant) -> bool {
        self.active && now.duration_since(self.seen) <= DEMAND_GRACE
    }
}

impl Traffic {
    pub(crate) fn new(bytes_per_second: u64) -> Self {
        let capacity = quantum_bytes(bytes_per_second);
        Self {
            capacity,
            state: Mutex::new(State {
                next_id: 0,
                next: Instant::now() + QUANTUM_INTERVAL,
                remaining: capacity,
                turn: 0,
                directions: BTreeMap::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        sync::lock(&self.state)
    }

    pub(crate) fn direction(self: &Arc<Self>) -> Result<Ticket> {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or_else(|| Error::internal("relay I/O generation exhausted"))?;
        state.directions.insert(
            id,
            Demand {
                active: false,
                seen: Instant::now(),
                used: 0,
            },
        );
        Ok(Ticket {
            traffic: Arc::clone(self),
            id,
        })
    }
}

pub(crate) struct Ticket {
    traffic: Arc<Traffic>,

    id: u64,
}

impl Ticket {
    pub(crate) fn take(&self, maximum: usize) -> Result<(usize, Instant)> {
        let mut state = self.traffic.lock();
        let now = Instant::now();
        if now >= state.next {
            state.remaining = self.traffic.capacity;
            state.next = now + QUANTUM_INTERVAL;
            state.turn = state.turn.wrapping_add(self.traffic.capacity);
            for demand in state.directions.values_mut() {
                demand.used = 0;
            }
        }

        let demand = state
            .directions
            .get_mut(&self.id)
            .ok_or_else(|| Error::internal("relay I/O lease lost"))?;
        demand.active = true;
        demand.seen = now;
        let active = len_u64(
            state
                .directions
                .values()
                .filter(|demand| demand.is_live(now))
                .count(),
        );
        let share = if self.traffic.capacity >= active {
            self.traffic.capacity / active.max(1)
        } else {
            // At tiny rates a quantum can contain fewer bytes than directions.
            // Rotate those bytes rather than always rewarding the first poller.
            let rank = state
                .directions
                .iter()
                .filter(|(_, demand)| demand.is_live(now))
                .position(|(id, _)| *id == self.id)
                .map(len_u64)
                .ok_or_else(|| Error::internal("relay I/O demand lost"))?;
            u64::from((rank + active - state.turn % active) % active < self.traffic.capacity)
        };
        let demand = state
            .directions
            .get(&self.id)
            .ok_or_else(|| Error::internal("relay I/O lease lost"))?;
        let count = grant(
            share.saturating_sub(demand.used).min(state.remaining),
            maximum.min(IO_CHUNK),
        );
        state.remaining -= len_u64(count);
        if let Some(demand) = state.directions.get_mut(&self.id) {
            demand.used += len_u64(count);
        }
        Ok((count, state.next))
    }

    pub(crate) fn complete(&self, granted: usize, used: usize, epoch: Instant, pending: bool) {
        let mut state = self.traffic.lock();
        if state.next == epoch {
            let unused = len_u64(granted - used);
            state.remaining = (state.remaining + unused).min(self.traffic.capacity);
            if let Some(demand) = state.directions.get_mut(&self.id) {
                demand.used = demand.used.saturating_sub(unused);
            }
        }

        if let Some(demand) = state.directions.get_mut(&self.id) {
            // Pending socket I/O registers its own wakeup. It needs no byte share
            // until that wakeup polls this direction again.
            demand.active = used > 0 && !pending;
        }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        self.traffic.lock().directions.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use tokio::time;

    use super::*;

    #[tokio::test]
    async fn test_tiny_allowance_rotates_between_waiting_directions_and_releases_leases() -> Result
    {
        let traffic = Arc::new(Traffic::new(50));
        let tickets = [
            traffic.direction()?,
            traffic.direction()?,
            traffic.direction()?,
        ];
        let mut counts = [0; 3];
        // Register all demands before measuring rotation across refill windows.
        for ticket in &tickets {
            let (bytes, epoch) = ticket.take(1)?;
            if bytes > 0 {
                ticket.complete(bytes, bytes, epoch, false);
            }
        }
        for _ in 0..6 {
            time::sleep(QUANTUM_INTERVAL + Duration::from_millis(5)).await;
            for (index, ticket) in tickets.iter().enumerate() {
                let (bytes, epoch) = ticket.take(1)?;
                counts[index] += bytes;
                if bytes > 0 {
                    ticket.complete(bytes, bytes, epoch, false);
                }
            }
        }
        assert!(counts.into_iter().all(|count| count > 0));
        assert_eq!(counts.into_iter().sum::<usize>(), 6);
        drop(tickets);
        assert!(traffic.lock().directions.is_empty());
        Ok(())
    }
}
