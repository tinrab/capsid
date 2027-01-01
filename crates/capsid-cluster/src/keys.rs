use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_attempt::keys::{KeyRequest, Keys, Lookup, Sealed};
use capsid_core::{ErrorReport, sync::lock};
use capsid_error::{Error, Result};
use capsid_guest_gateway::{GuestCall, GuestOperation, GuestReply, leader::Leader};
use capsid_host::secret::SealingKey;
use tokio::runtime::Handle;

const ASK_TIMEOUT: Duration = Duration::from_secs(10);

// How long a refusal stands before the next lookup asks again.
const RETRY_DELAY: Duration = Duration::from_secs(2);

enum Asked {
    Waiting,
    Ready(SealingKey),
    Refused { reason: String, at: Instant },
}

// Asks the leader for the keys of checkpoints and volumes on the agent's runtime and keeps each
// answer until the worker's next lookup takes it.
pub(crate) struct LeaderKeys {
    leader: Arc<dyn Leader>,

    runtime: Handle,

    asked: Arc<Mutex<HashMap<KeyRequest, Asked>>>,
}

impl LeaderKeys {
    pub(crate) fn new(leader: Arc<dyn Leader>, runtime: Handle) -> Self {
        Self {
            leader,
            runtime,
            asked: Arc::default(),
        }
    }
}

impl Keys for LeaderKeys {
    fn lookup(&self, request: KeyRequest) -> Lookup {
        let mut asked = lock(&self.asked);
        match asked.remove(&request) {
            Some(Asked::Ready(key)) => return Lookup::Ready(key),
            Some(Asked::Waiting) => {
                asked.insert(request, Asked::Waiting);
                return Lookup::Waiting;
            }
            Some(Asked::Refused { reason, at }) if at.elapsed() < RETRY_DELAY => {
                let lookup = Lookup::Refused(reason.clone());
                asked.insert(request, Asked::Refused { reason, at });
                return lookup;
            }
            Some(Asked::Refused { .. }) | None => {}
        }

        asked.insert(request, Asked::Waiting);
        let (leader, answers) = (Arc::clone(&self.leader), Arc::clone(&self.asked));
        self.runtime.spawn(async move {
            let answer = match ask(&*leader, request).await {
                Ok(key) => Asked::Ready(key),
                Err(error) => Asked::Refused {
                    reason: error.report().to_string(),
                    at: Instant::now(),
                },
            };
            lock(&answers).insert(request, answer);
        });
        Lookup::Waiting
    }
}

async fn ask(leader: &dyn Leader, request: KeyRequest) -> Result<SealingKey> {
    let call = GuestCall {
        instance: request.instance,
        attempt: request.attempt,
        script: None,
        operation: match request.sealed {
            Sealed::Checkpoint(checkpoint) => GuestOperation::CheckpointKey(checkpoint),
            Sealed::Volume(volume) => GuestOperation::VolumeKey(volume),
        },
    };
    let reply = capsid_host::with_deadline(ASK_TIMEOUT, "key", leader.answer(call)).await??;
    let GuestReply::Key(key) = reply else {
        return Err(Error::unexpected_reply("the leader"));
    };
    Ok(SealingKey::from_bytes(&key)?)
}
