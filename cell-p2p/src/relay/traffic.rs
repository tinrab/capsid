use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio::time::Instant;

use crate::{
    Error,
    traffic::{IO_CHUNK, QUANTUM},
};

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

impl Traffic {
    pub(crate) fn new(bytes_per_second: u64) -> Self {
        let capacity = bytes_per_second / 50;
        Self {
            capacity,
            state: Mutex::new(State {
                next_id: 0,
                next: Instant::now() + QUANTUM,
                remaining: capacity,
                turn: 0,
                directions: BTreeMap::new(),
            }),
        }
    }

    fn lock(&self) -> io::Result<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| io::Error::other(Error::Poisoned("relay byte accounting")))
    }

    pub(crate) fn direction(self: &Arc<Self>) -> io::Result<Ticket> {
        let mut state = self.lock()?;
        let id = state.next_id;
        state.next_id = id
            .checked_add(1)
            .ok_or_else(|| io::Error::other(Error::Accounting("relay I/O generation exhausted")))?;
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
    pub(crate) fn take(&self, maximum: usize) -> io::Result<(usize, Instant)> {
        let mut state = self.traffic.lock()?;
        let now = Instant::now();
        if now >= state.next {
            state.remaining = self.traffic.capacity;
            state.next = now + QUANTUM;
            state.turn = state.turn.wrapping_add(self.traffic.capacity);
            for demand in state.directions.values_mut() {
                demand.used = 0;
            }
        }

        let demand = state
            .directions
            .get_mut(&self.id)
            .ok_or_else(|| io::Error::other(Error::Accounting("relay I/O lease lost")))?;
        demand.active = true;
        demand.seen = now;
        // A completed write cannot reserve a share forever while its owner waits
        // for application data. Keep a short grace period across refill wakeups.
        let active = state
            .directions
            .values()
            .filter(|demand| demand.active && now.duration_since(demand.seen) <= QUANTUM * 4)
            .count() as u64;
        let share = if self.traffic.capacity >= active {
            self.traffic.capacity / active.max(1)
        } else {
            // At tiny rates a quantum can contain fewer bytes than directions.
            // Rotate those bytes rather than always rewarding the first poller.
            let rank = state
                .directions
                .iter()
                .filter(|(_, demand)| {
                    demand.active && now.duration_since(demand.seen) <= QUANTUM * 4
                })
                .position(|(id, _)| *id == self.id)
                .ok_or_else(|| io::Error::other(Error::Accounting("relay I/O demand lost")))?
                as u64;
            u64::from((rank + active - state.turn % active) % active < self.traffic.capacity)
        };
        let demand = state
            .directions
            .get(&self.id)
            .ok_or_else(|| io::Error::other(Error::Accounting("relay I/O lease lost")))?;
        let count = share
            .saturating_sub(demand.used)
            .min(state.remaining)
            .min(maximum.min(IO_CHUNK) as u64);
        state.remaining -= count;
        if let Some(demand) = state.directions.get_mut(&self.id) {
            demand.used += count;
        }
        Ok((count as usize, state.next))
    }

    pub(crate) fn complete(
        &self,
        granted: usize,
        used: usize,
        epoch: Instant,
        pending: bool,
    ) -> io::Result<()> {
        let mut state = self.traffic.lock()?;
        if state.next == epoch {
            let unused = (granted - used) as u64;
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
        Ok(())
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        // Poisoned accounting already fails I/O. Still release the registration
        // so resource ownership cannot accumulate after an unrelated task panic.
        let mut state = self
            .traffic
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.directions.remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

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
                ticket.complete(bytes, bytes, epoch, false)?;
            }
        }
        for _ in 0..6 {
            tokio::time::sleep(QUANTUM + std::time::Duration::from_millis(5)).await;
            for (index, ticket) in tickets.iter().enumerate() {
                let (bytes, epoch) = ticket.take(1)?;
                counts[index] += bytes;
                if bytes > 0 {
                    ticket.complete(bytes, bytes, epoch, false)?;
                }
            }
        }
        assert!(counts.into_iter().all(|count| count > 0));
        assert_eq!(counts.into_iter().sum::<usize>(), 6);
        drop(tickets);
        assert!(traffic.lock()?.directions.is_empty());
        Ok(())
    }
}
