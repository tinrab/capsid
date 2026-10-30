//! Relay-server transit limits below the upstream forwarding handlers.

use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::io::{AsyncRead, AsyncWrite};
use serde::Serialize;
use tokio::time::{Instant, Sleep};

use crate::{PeerId, RelayLimits};

mod traffic;

/// Bounded counters for actual I/O through the relay server's multiplexed streams.
#[derive(Clone, Debug, Default, Serialize)]
pub struct RelayTraffic {
    /// Bytes read, including protocol negotiation and encrypted circuit payloads.
    pub bytes_read: u64,
    /// Bytes written. Forwarded bytes are also counted when read on the other leg.
    pub bytes_written: u64,
    /// I/O polls delayed because the shared byte allowance was empty.
    pub rate_waits: u64,
    /// Substreams fenced after no successful I/O for their idle deadline.
    pub idle_timeouts: u64,
}

/// Current bounded relay-server state. It conveys no Cell enrollment authority.
#[derive(Clone, Debug, Serialize)]
pub struct RelayStatus {
    /// Accepted relay budgets.
    pub limits: RelayLimits,
    /// Peers whose relay reservations are currently accepted.
    pub reservations: BTreeSet<PeerId>,
    /// Accepted circuits that have not yet closed.
    pub active_circuits: usize,
    /// Total accepted circuits in this runtime incarnation.
    pub accepted_circuits: u64,
    /// Reservation requests denied by the relay.
    pub denied_reservations: u64,
    /// Circuit requests denied by the relay.
    pub denied_circuits: u64,
    /// Accepted circuits that closed with a forwarding error.
    pub failed_circuits: u64,
    /// Actual transit I/O counters across all connections.
    pub traffic: RelayTraffic,
}

impl RelayStatus {
    pub(crate) fn new(limits: RelayLimits) -> Self {
        Self {
            limits,
            reservations: BTreeSet::new(),
            active_circuits: 0,
            accepted_circuits: 0,
            denied_reservations: 0,
            denied_circuits: 0,
            failed_circuits: 0,
            traffic: RelayTraffic::default(),
        }
    }

    pub(crate) fn event(&mut self, event: libp2p::relay::Event) {
        use libp2p::relay::Event;
        match event {
            Event::ReservationReqAccepted { src_peer_id, .. } => {
                self.reservations.insert(src_peer_id);
            }
            Event::ReservationClosed { src_peer_id }
            | Event::ReservationTimedOut { src_peer_id } => {
                self.reservations.remove(&src_peer_id);
            }
            Event::ReservationReqDenied { .. } => {
                self.denied_reservations = self.denied_reservations.saturating_add(1);
            }
            Event::CircuitReqAccepted { .. } => {
                self.active_circuits = self.active_circuits.saturating_add(1);
                self.accepted_circuits = self.accepted_circuits.saturating_add(1);
            }
            Event::CircuitReqDenied { .. } => {
                self.denied_circuits = self.denied_circuits.saturating_add(1);
            }
            Event::CircuitClosed { error, .. } => {
                self.active_circuits = self.active_circuits.saturating_sub(1);
                if error.is_some() {
                    self.failed_circuits = self.failed_circuits.saturating_add(1);
                }
            }
            _ => {}
        }
    }
}

pub(crate) struct Budget {
    traffic: Arc<traffic::Traffic>,
    idle: Duration,
    read: AtomicU64,
    written: AtomicU64,
    waits: AtomicU64,
    expired: AtomicU64,
}

impl Budget {
    pub fn new(limits: &RelayLimits) -> Self {
        Self {
            traffic: Arc::new(traffic::Traffic::new(limits.bytes_per_second)),
            idle: Duration::from_secs(limits.idle_seconds),
            read: AtomicU64::new(0),
            written: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            expired: AtomicU64::new(0),
        }
    }

    pub fn snapshot(&self) -> RelayTraffic {
        RelayTraffic {
            bytes_read: self.read.load(Ordering::Relaxed),
            bytes_written: self.written.load(Ordering::Relaxed),
            rate_waits: self.waits.load(Ordering::Relaxed),
            idle_timeouts: self.expired.load(Ordering::Relaxed),
        }
    }
}

fn add(counter: &AtomicU64, value: u64) {
    counter.update(Ordering::Relaxed, Ordering::Relaxed, |previous| {
        previous.saturating_add(value)
    });
}

struct Direction {
    idle: Pin<Box<Sleep>>,
    allowance: Pin<Box<Sleep>>,
    ticket: traffic::Ticket,
}

impl Direction {
    fn create(deadline: Instant, traffic: &Arc<traffic::Traffic>) -> io::Result<Self> {
        Ok(Self {
            idle: Box::pin(tokio::time::sleep_until(deadline)),
            allowance: Box::pin(tokio::time::sleep(Duration::ZERO)),
            ticket: traffic.direction()?,
        })
    }
}

struct Policy {
    budget: Arc<Budget>,
    deadline: Instant,
    read: Direction,
    write: Direction,
    expired: bool,
}

impl Policy {
    fn create(budget: Arc<Budget>) -> io::Result<Self> {
        let deadline = Instant::now() + budget.idle;
        Ok(Self {
            read: Direction::create(deadline, &budget.traffic)?,
            write: Direction::create(deadline, &budget.traffic)?,
            budget,
            deadline,
            expired: false,
        })
    }

    fn check(&mut self, read: bool, cx: &mut Context<'_>) -> io::Result<()> {
        if !self.expired && Instant::now() >= self.deadline {
            self.expired = true;
            add(&self.budget.expired, 1);
        }
        if self.expired {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "relay substream idle deadline expired",
            ));
        }
        // Each half has its own timer registration so split I/O tasks retain
        // independent wakers. Activity on either half advances the shared deadline.
        let direction = if read {
            &mut self.read
        } else {
            &mut self.write
        };
        direction.idle.as_mut().reset(self.deadline);
        let _ = direction.idle.as_mut().poll(cx);
        Ok(())
    }

    fn allowance(
        &mut self,
        maximum: usize,
        read: bool,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<(usize, Instant)>> {
        let direction = if read {
            &mut self.read
        } else {
            &mut self.write
        };
        let (count, next) = direction.ticket.take(maximum)?;
        if count > 0 {
            return Poll::Ready(Ok((count, next)));
        }
        add(&self.budget.waits, 1);
        direction.allowance.as_mut().reset(next);
        if direction.allowance.as_mut().poll(cx).is_ready() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }

    fn progress(&mut self, bytes: usize, read: bool) {
        if bytes > 0 {
            self.deadline = Instant::now() + self.budget.idle;
            add(
                if read {
                    &self.budget.read
                } else {
                    &self.budget.written
                },
                bytes as u64,
            );
        }
    }
}

/// The adapter applies to every substream on a configured relay server, including
/// upstream HOP/STOP forwarding. It does not parse or decrypt circuit payloads.
/// Non-relay runtimes pass I/O through without timers or byte accounting.
pub(crate) struct Io<S> {
    inner: S,
    policy: Option<Policy>,
}

impl<S> Io<S> {
    pub fn create(inner: S, budget: Option<Arc<Budget>>) -> io::Result<Self> {
        Ok(Self {
            inner,
            policy: budget.map(Policy::create).transpose()?,
        })
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Io<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(policy) = &mut this.policy else {
            return Pin::new(&mut this.inner).poll_read(cx, bytes);
        };
        policy.check(true, cx)?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let (maximum, epoch) = futures_util::ready!(policy.allowance(bytes.len(), true, cx))?;
        let result = Pin::new(&mut this.inner).poll_read(cx, &mut bytes[..maximum]);
        let count = match &result {
            Poll::Ready(Ok(count)) => *count,
            _ => 0,
        };
        policy
            .read
            .ticket
            .complete(maximum, count, epoch, result.is_pending())?;
        policy.progress(count, true);
        result
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Io<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let Some(policy) = &mut this.policy else {
            return Pin::new(&mut this.inner).poll_write(cx, bytes);
        };
        policy.check(false, cx)?;
        if bytes.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let (maximum, epoch) = futures_util::ready!(policy.allowance(bytes.len(), false, cx))?;
        let result = Pin::new(&mut this.inner).poll_write(cx, &bytes[..maximum]);
        let count = match &result {
            Poll::Ready(Ok(count)) => *count,
            _ => 0,
        };
        policy
            .write
            .ticket
            .complete(maximum, count, epoch, result.is_pending())?;
        policy.progress(count, false);
        result
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(policy) = &mut this.policy {
            policy.check(false, cx)?;
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Some(policy) = &mut this.policy {
            policy.check(false, cx)?;
        }
        Pin::new(&mut this.inner).poll_close(cx)
    }
}
