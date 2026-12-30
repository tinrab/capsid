use std::{
    collections::{BTreeMap, VecDeque},
    fmt::{self, Display},
    mem,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{Category, ErrorReport, diagnostic, uuid::Uuid};
use capsid_error::{Error, Result};
use capsid_model::{
    Instance, InstanceId, Name, ObservedState, RequestId,
    api::route,
    fork::{Fork, ForkRequest},
};
use tokio::time::sleep;

use crate::output::Output;

// The daemon forgets a fork's place in line once it isn't asked for anymore.
const ASK_INTERVAL: Duration = Duration::from_secs(1);

// How many forks wait in line at once: enough that the next one finds room soon
// after another, and few enough that idle sandboxes don't all sleep for them.
const IN_LINE: usize = 4;

// What became of the forks.
#[derive(Default, PartialEq, Eq)]
struct Tally {
    running: usize,

    asleep: usize,

    starting: usize,

    waiting: usize,

    stopped: usize,

    failed: usize,
}

impl Tally {
    fn settled(&self) -> bool {
        self.starting == 0 && self.waiting == 0
    }
}

impl Display for Tally {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "forks: {} running", self.running)?;
        for (count, state) in [
            (self.asleep, "asleep"),
            (self.starting, "starting"),
            (self.waiting, "waiting for room"),
            (self.stopped, "stopped"),
            (self.failed, "failed"),
        ] {
            if count > 0 {
                write!(formatter, ", {count} {state}")?;
            }
        }
        Ok(())
    }
}

struct Forks<'a> {
    client: &'a Client,

    route: String,

    request: ForkRequest,

    // With the request that asks for each, which is the same every time.
    waiting: VecDeque<(Name, RequestId)>,

    // Whether the reason why forks wait was given.
    refused: bool,

    started: Vec<InstanceId>,

    failed: BTreeMap<InstanceId, Category>,

    output: Output,
}

// One of several requests that one of the user's becomes, the same whenever that
// is repeated.
fn step(request: RequestId, number: u128) -> RequestId {
    RequestId::from_uuid(Uuid::from_u128(request.as_uuid().as_u128() ^ number))
}

// Asks for each fork alone and keeps those that start, until none waits.
pub(crate) async fn start_forks(
    client: &Client,
    route: String,
    request: ForkRequest,
    output: Output,
) -> Result<Vec<InstanceId>> {
    let mut forks = Forks {
        client,
        route,
        waiting: request
            .names
            .iter()
            .zip(1..)
            .map(|(name, number)| (name.clone(), step(request.request_id, number)))
            .collect(),
        request,
        refused: false,
        started: Vec::new(),
        failed: BTreeMap::new(),
        output,
    };
    let mut reported = Tally::default();
    loop {
        forks.ask().await?;
        let tally = forks.tally().await?;
        if tally != reported {
            output.progress(&tally);
        }

        if tally.settled() {
            break;
        }

        reported = tally;
        sleep(ASK_INTERVAL).await;
    }

    if let Some(category) = forks.failed.values().next() {
        return Err(Error::failure(
            *category,
            format!(
                "{} of {} forks failed; the others are kept",
                forks.failed.len(),
                forks.request.names.len()
            ),
        ));
    }
    Ok(forks.started)
}

impl Forks<'_> {
    async fn ask(&mut self) -> Result<()> {
        let mut refused = Vec::new();
        while refused.len() < IN_LINE
            && let Some((name, request_id)) = self.waiting.pop_front()
        {
            let request = ForkRequest {
                request_id,
                names: vec![name.clone()],
                queued: true,
                ..self.request.clone()
            };
            match self.client.post::<_, Fork>(&self.route, &request).await {
                Ok(fork) => self.started.extend(fork.instances),
                Err(error) if error.is_busy() => {
                    if !mem::replace(&mut self.refused, true) {
                        self.output
                            .progress(format_args!("fork {name} waits: {}", error.report()));
                    }

                    refused.push((name, request_id));
                }
                Err(error) => return Err(error.into()),
            }
        }

        for fork in refused.into_iter().rev() {
            self.waiting.push_front(fork);
        }
        Ok(())
    }

    async fn tally(&mut self) -> Result<Tally> {
        let instances: Vec<Instance> = self.client.list(route::INSTANCES).await?;
        let instances: BTreeMap<_, _> = instances
            .into_iter()
            .map(|instance| (instance.id, instance))
            .collect();
        let mut tally = Tally {
            waiting: self.waiting.len(),
            ..Tally::default()
        };
        for id in &self.started {
            let Some(instance) = instances.get(id) else {
                tally.stopped += 1;
                continue;
            };
            if instance.asleep() {
                tally.asleep += 1;
                continue;
            }

            match &instance.observed {
                ObservedState::Pending { .. } | ObservedState::Unknown { .. } => {
                    tally.starting += 1;
                }
                ObservedState::Running { .. } => tally.running += 1,
                ObservedState::Failed {
                    category, reason, ..
                } => {
                    tally.failed += 1;
                    let category = category.unwrap_or(Category::Internal);
                    if self.failed.insert(*id, category).is_none() {
                        diagnostic::warning!("fork {} failed: {reason}", instance.spec.name);
                    }
                }
                ObservedState::Stopped { .. }
                | ObservedState::Interrupted { .. }
                | ObservedState::Deleting
                | ObservedState::Removed => tally.stopped += 1,
            }
        }
        Ok(tally)
    }
}
