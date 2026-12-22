use std::{
    future,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{Category, io_category, sync::lock, testing::Result};
use capsid_model::EgressGrantId;
use tokio::{
    io::{self, AsyncReadExt as _, AsyncWriteExt as _},
    time,
};

use super::*;
use crate::{
    access::{Destination, Operation},
    grants::{Response, Target},
};

struct Fixture {
    reservation: Reservation,

    limit: u64,

    charged: Mutex<u64>,

    calls: AtomicUsize,

    unavailable: AtomicBool,
}

impl Authority for Fixture {
    fn request(&self, action: Action) -> impl Future<Output = crate::Result<Authorized>> + Send {
        future::ready(self.respond(action))
    }
}

impl Fixture {
    fn respond(&self, action: Action) -> crate::Result<Authorized> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.unavailable.load(Ordering::Relaxed) {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "fixture authority unavailable",
            )
            .into());
        }
        let Action::Credit { id, through_bytes } = action else {
            return Err(Error::internal("unexpected fixture action"));
        };
        if id != self.reservation.id {
            return Err(Error::internal("wrong operation"));
        }
        let mut charged = lock(&self.charged);
        *charged = (*charged).max(through_bytes.min(self.limit));
        let mut reservation = self.reservation.clone();
        reservation.bytes = *charged;
        Ok(Authorized {
            sent_at: Instant::now(),
            response: Response {
                answered_at: UnixMillis::from_ms(1000),
                reply: Reply::Reservation(reservation),
            },
        })
    }
}

fn fixture(limit: u64) -> Result<Arc<Fixture>> {
    Ok(Arc::new(Fixture {
        reservation: Reservation {
            id: RequestId::new(),
            grant: EgressGrantId::new(),
            target: Target::Proxy {
                destination: Destination::authority("example.com:443", None)?,
                operation: Operation::Connect,
            },
            bytes: 0,
            state: OperationState::Dispatched,
            expires_at: UnixMillis::from_ms(31_000),
            idle_seconds: 5,
        },
        limit,
        charged: Mutex::new(0),
        calls: AtomicUsize::new(0),
        unavailable: AtomicBool::new(false),
    }))
}

#[tokio::test]
async fn test_read_and_write_share_one_credit_pool_and_cannot_forward_an_extra_byte() -> Result {
    let authority = fixture(5)?;
    let (inner, mut peer) = io::duplex(64);
    let activity = Activity::new();
    let mut stream = Metered::create(
        inner,
        Arc::clone(&authority),
        &authority.reservation,
        Instant::now() + Duration::from_secs(30),
        activity,
    )?;
    stream.write_all(b"ab").await?;
    let mut sent = [0; 2];
    peer.read_exact(&mut sent).await?;
    assert_eq!(&sent, b"ab");
    peer.write_all(b"xyz").await?;
    let mut received = [0; 3];
    stream.read_exact(&mut received).await?;
    assert_eq!(&received, b"xyz");
    assert_eq!(authority.calls.load(Ordering::Relaxed), 1);
    let error = stream
        .write_all(b"!")
        .await
        .err()
        .ok_or("extra byte was forwarded")?;
    assert_eq!(io_category(&error), Category::QuotaExceeded);
    let mut extra = [0; 1];
    assert!(
        time::timeout(Duration::from_millis(20), peer.read(&mut extra))
            .await
            .is_err()
    );
    assert_eq!(
        *authority.charged.lock().map_err(|_| "fixture poisoned")?,
        5
    );
    Ok(())
}

#[tokio::test]
async fn test_expired_or_unavailable_authority_does_not_write_to_the_underlying_stream() -> Result {
    for expired in [false, true] {
        let authority = fixture(4096)?;
        authority.unavailable.store(true, Ordering::Relaxed);
        let (inner, mut peer) = io::duplex(64);
        let activity = Activity::new();
        let deadline = if expired {
            Instant::now() - Duration::from_secs(1)
        } else {
            Instant::now() + Duration::from_secs(30)
        };
        let mut stream = Metered::create(
            inner,
            Arc::clone(&authority),
            &authority.reservation,
            deadline,
            activity,
        )?;
        assert!(stream.write_all(b"secret request").await.is_err());
        assert_eq!(
            authority.calls.load(Ordering::Relaxed),
            usize::from(!expired)
        );
        let mut byte = [0; 1];
        assert!(
            time::timeout(Duration::from_millis(20), peer.read(&mut byte))
                .await
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn test_network_latency_consumes_deadline_without_relying_on_worker_wall_clock() -> Result {
    let fixture = fixture(4096)?;
    let authorized = Authorized {
        sent_at: Instant::now() - Duration::from_secs(2),
        response: Response {
            answered_at: UnixMillis::from_ms(1000),
            reply: Reply::Reservation(fixture.reservation.clone()),
        },
    };
    assert!(authorized.deadline(UnixMillis::from_ms(2000)).is_err());
    assert!(
        authorized
            .deadline(UnixMillis::from_ms(1000 + 3_600_001))
            .is_err()
    );
    Ok(())
}
