use std::{sync::Arc, time::Duration};

use capsid_core::{ErrorReport, diagnostic, sync::lock};
use capsid_model::{
    event,
    script::{EventClaim, EventLease},
};
use capsid_protocol::ContentDigest;
use tokio::time;

use crate::{
    catalog::{Catalog, LEASE_INTERVAL},
    error::{Error, Result},
    invocation::{Answer, Event},
};

// The longest one read waits for new events; well inside the lease, which
// each read renews.
const EVENT_WAIT_MS: u64 = 10_000;

// A handler that throws gets its event this many times before the host skips
// it, so one bad event does not stop every later one.
const EVENT_ATTEMPTS: u32 = 5;

// The wait before a handler that threw gets its event again, once more for
// each time in a row.
const EVENT_RETRY_DELAY: Duration = Duration::from_secs(1);

impl Catalog {
    // Starts delivering the events of each script whose active version
    // declares some; only the host that holds a script's lease delivers.
    pub(crate) fn deliver(self: &Arc<Self>) {
        for script in self.scripts().iter() {
            if script.active.is_none() || script.events.is_empty() {
                continue;
            }

            let name = script.name.to_string();
            if !lock(&self.delivering).insert(name.clone()) {
                continue;
            }

            let catalog = Arc::clone(self);
            tokio::spawn(async move {
                catalog.deliver_events(&name).await;
                lock(&catalog.delivering).remove(&name);
            });
        }
    }

    // Delivers a script's events in order while it declares some: claims the
    // lease, reads past the cursor as the script, runs `event` for each, and
    // reports how far it got with the next claim.
    async fn deliver_events(&self, name: &str) {
        let mut delivered = None;
        let mut failures = 0;
        loop {
            let Some(active) = self.active(name, |script| !script.events.is_empty()) else {
                return;
            };
            if self.refused().is_some() {
                time::sleep(LEASE_INTERVAL).await;
                continue;
            }

            let claim = EventClaim { delivered };
            let lease: EventLease = match self
                .guest
                .post(&format!("/scripts/{name}/events"), &claim)
                .await
            {
                Ok(lease) => lease,
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: claiming the events of script {name} failed: {}",
                        error.report()
                    );
                    time::sleep(LEASE_INTERVAL).await;
                    continue;
                }
            };
            // The claim took it; one that failed sends it again.
            delivered = None;
            if !lease.held {
                time::sleep(LEASE_INTERVAL).await;
                continue;
            }

            let path = format!("/events?after={}&wait_ms={EVENT_WAIT_MS}", lease.after);
            let page: event::Page = match self.guest.get_as(&path, name).await {
                Ok(page) => page,
                Err(error) => {
                    diagnostic::warning!(
                        "capsid-isolate: reading the events of script {name} failed: {}",
                        error.report()
                    );
                    time::sleep(LEASE_INTERVAL).await;
                    continue;
                }
            };
            let mut through = lease.after;
            let mut finished = true;
            for event in page.events {
                let sequence = event.sequence;
                let handled = match self.run_event(&active, event).await {
                    Ok(handled) => handled,
                    Err(error) => {
                        diagnostic::warning!(
                            "capsid-isolate: script {name} did not get event {sequence}: {}",
                            error.report()
                        );
                        finished = false;
                        time::sleep(LEASE_INTERVAL).await;
                        break;
                    }
                };
                if handled {
                    failures = 0;
                    through = sequence;
                    continue;
                }

                failures += 1;
                if failures < EVENT_ATTEMPTS {
                    finished = false;
                    time::sleep(EVENT_RETRY_DELAY * failures).await;
                    break;
                }

                diagnostic::warning!(
                    "capsid-isolate: script {name} skipped event {sequence} after {EVENT_ATTEMPTS} failures"
                );
                failures = 0;
                through = sequence;
            }

            if finished {
                through = through.max(page.next);
            }
            if through > lease.after {
                delivered = Some(through);
            }
        }
    }

    // Runs the `event` handler once: whether it returned, or an error when the
    // event never reached it.
    async fn run_event(&self, active: &ContentDigest, event: event::Event) -> Result<bool> {
        let version = self.version(active.clone()).await?;
        let event = Event::Delivered(Box::new(event));
        match self.pool.invoke(version, event).await? {
            Answer::Completed => Ok(true),
            Answer::Unloadable(error) => {
                Err(Error::internal("the script could not be loaded").with_source(error))
            }
            Answer::Unavailable(reason) => Err(Error::busy(reason)),
            Answer::Response(_)
            | Answer::Failed
            | Answer::Exceeded(_)
            | Answer::TimedOut
            | Answer::Reset(_)
            | Answer::Full(_) => Ok(false),
        }
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{ProjectId, script::Limits};

    use super::*;
    use crate::tests::{durables::host, esm, version};

    #[tokio::test]
    async fn test_an_event_that_no_handler_saw_is_not_a_failure_of_the_handler() -> Result {
        let host = host("export class Room {}")?;
        let catalog = &host.catalog;
        let event: event::Event = serde_json::from_value(serde_json::json!({
            "sequence": 7,
            "at": 1,
            "project": ProjectId::DEFAULT,
            "kind": "instance",
            "object": "web",
            "change": "updated",
            "state": "running",
        }))?;
        for (source, handled) in [
            ("export default { event() {} };", Some(true)),
            (
                r#"export default { event() { throw new Error("boom"); } };"#,
                Some(false),
            ),
            (r#"import "missing"; export default {};"#, None),
        ] {
            let version = version(vec![esm("index.js", source)], Limits::default())?;
            catalog.preload(Arc::clone(&version));
            let ran = catalog.run_event(&version.id, event.clone()).await;
            assert_eq!(ran.ok(), handled, "{source}");
        }

        // The guest API has the version, and none listens in a test.
        let unknown = ContentDigest::of(b"unknown");
        assert!(catalog.run_event(&unknown, event).await.is_err());
        Ok(())
    }
}
