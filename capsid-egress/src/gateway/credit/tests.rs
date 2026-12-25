use std::{
    future,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use capsid_core::{sync::lock, testing::Result};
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
            idle_ms: 5_000,
        },
        limit,
        charged: Mutex::new(0),
        calls: AtomicUsize::new(0),
        unavailable: AtomicBool::new(false),
    }))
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
