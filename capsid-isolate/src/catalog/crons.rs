use std::sync::Arc;

use capsid_core::{ErrorReport, diagnostic, sync::lock};
use capsid_model::{
    job::schedule::Schedule,
    script::{Claimed, CronClaim},
    time::UnixMillis,
};
use capsid_protocol::ContentDigest;

use crate::{catalog::Catalog, error::Result, invocation::Event};

impl Catalog {
    // Claims each cron slot that came, and runs the scheduled handler when
    // this host's claim wins.
    pub(crate) fn run_crons(self: &Arc<Self>) {
        // A used-up budget holds crons as it refuses requests; a slot that
        // passes meanwhile is skipped, as it is on a host that was down.
        if self.refused().is_some() {
            return;
        }

        let now = UnixMillis::now();
        for script in self.scripts().iter() {
            let Some(active) = &script.active else {
                continue;
            };
            for (index, expression) in script.crons.iter().enumerate() {
                let Some(last) = script.cron_slots.get(index) else {
                    continue;
                };
                let Ok(schedule) = Schedule::create(expression, None) else {
                    continue;
                };
                let Some(slot) = schedule.due(*last, now) else {
                    continue;
                };
                let key = (script.name.to_string(), index);
                {
                    let mut claims = lock(&self.claims);
                    if claims.get(&key).is_some_and(|claimed| *claimed >= slot) {
                        continue;
                    }

                    claims.insert(key.clone(), slot);
                }

                let catalog = Arc::clone(self);
                let name = script.name.to_string();
                let cron = expression.clone();
                let active = active.clone();
                tokio::spawn(async move {
                    if let Err(error) = catalog.run_cron(&name, active, index, cron, slot).await {
                        diagnostic::warning!(
                            "capsid-isolate: cron of script {name} failed: {}",
                            error.report()
                        );
                        // The next refresh asks again, unless a later slot
                        // came meanwhile.
                        lock(&catalog.claims).retain(|claimed, at| *claimed != key || *at != slot);
                    }
                });
            }
        }
    }

    // Asks the controller for the slot, and runs the handler when this host
    // gets it. The version loads first, so a failure to load it leaves the
    // slot to be claimed again.
    async fn run_cron(
        &self,
        name: &str,
        active: ContentDigest,
        index: usize,
        cron: String,
        slot: UnixMillis,
    ) -> Result<()> {
        let version = self.version(active).await?;
        let claim = CronClaim { cron: index, slot };
        let claimed: Claimed = self
            .guest
            .post(&format!("/scripts/{name}/crons"), &claim)
            .await?;
        if claimed.claimed {
            self.pool
                .invoke(version, Event::Scheduled { cron, slot })
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use capsid_core::testing::Result;
    use tokio::time;

    use super::*;
    use crate::tests::{ANSWER_TIMEOUT, durables::host};

    #[tokio::test]
    async fn test_a_cron_slot_is_claimed_again_after_a_request_for_it_failed() -> Result {
        let host = host("export class Room {}")?;
        let catalog = &host.catalog;
        let mut scripts = catalog.scripts().as_ref().clone();
        scripts[0].crons.push("* * * * *".to_owned());
        scripts[0].cron_slots.push(UnixMillis::from_ms(0));
        *lock(&catalog.scripts) = Arc::new(scripts);

        // No guest API listens in a test.
        catalog.run_crons();
        assert_eq!(lock(&catalog.claims).len(), 1);
        time::timeout(ANSWER_TIMEOUT, async {
            while !lock(&catalog.claims).is_empty() {
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;
        Ok(())
    }
}
