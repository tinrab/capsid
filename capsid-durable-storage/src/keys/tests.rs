use std::{num::NonZeroU16, time::Duration};

use capsid_core::testing::Result;
use capsid_model::{DurableClassId, InstanceId, ProjectId, durable::Limits};
use tokio::time;

use super::*;

fn seat(serial: bool) -> Seat {
    Seat {
        class: DurableClassId::new(),
        project: ProjectId::DEFAULT,
        key: "room-42".to_owned(),
        instance: InstanceId::new(),
        generation: 3,
        since: 1,
        port: NonZeroU16::MIN,
        serial,
        shard: Some(7),
        clients: Vec::new(),
        limits: Limits::default(),
    }
}

#[tokio::test(start_paused = true)]
async fn test_a_serial_sandbox_takes_one_request_at_a_time() -> Result {
    let keys = Keys::default();
    let seat = seat(true);
    let first = keys.enter(&seat).await?;

    // The second waits for the first.
    let waiting = {
        let (keys, seat) = (keys.clone(), seat.clone());
        tokio::spawn(async move { keys.enter(&seat).await.map(|_turn| ()) })
    };
    time::sleep(Duration::from_millis(10)).await;
    assert!(!waiting.is_finished());

    drop(first);
    waiting.await??;
    Ok(())
}
