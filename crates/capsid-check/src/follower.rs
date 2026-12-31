use std::time::{Duration, Instant};

use capsid_core::millis;
use capsid_history::{Answer, Stage};
use futures_util::{StreamExt as _, stream};
use tokio::time;

use crate::{
    api::Api,
    clients::{Database, Replica},
    error::{Error, Result},
    http::Address,
    plan::Service,
    report::Followed,
};

// How long after the last write a follower may lack some.
const LAG_TIMEOUT: Duration = Duration::from_mins(1);

const RETRY_INTERVAL: Duration = Duration::from_millis(200);

// How many keys are read at once.
const READS: usize = 8;

// A service that shows what the database has, some time later.
pub(crate) struct Follower(Replica);

impl Follower {
    pub(crate) async fn find(api: &Api<'_>, service: &Service) -> Result<Self> {
        let Service { workload, port } = service;
        let (_, instance) = api
            .replicas(workload)
            .await?
            .into_iter()
            .find(|(ordinal, _)| *ordinal == 0)
            .ok_or_else(|| Error::invalid(format!("{workload} has no replica to compare")))?;
        Ok(Self(Replica {
            name: workload.to_string(),
            address: Address {
                client: api.0.clone(),
                instance: instance.id,
                port: *port,
            },
        }))
    }

    pub(crate) fn replica(&self) -> &Replica {
        &self.0
    }

    // Waits until it answers every key as the database does, which nobody writes
    // to any more.
    pub(crate) async fn compare(&self, database: &Database<'_>) -> Result<Followed> {
        let started = Instant::now();
        let mut left = database.last_answers().await?;
        let keys = left.len();
        loop {
            let asking = left.into_iter().map(async |(asked, expected)| {
                let outcome = asked.ask(&self.0.address).await;
                let same = outcome.stage == Stage::Ok && outcome.answer == expected;
                (!same).then_some((asked, expected, outcome))
            });
            let different: Vec<_> = stream::iter(asking)
                .buffer_unordered(READS)
                .filter_map(async |different| different)
                .collect()
                .await;
            let after_ms = millis(started.elapsed());
            let Some((asked, expected, outcome)) = different.first() else {
                return Ok(Followed {
                    keys,
                    after_ms,
                    differs: None,
                });
            };
            if started.elapsed() >= LAG_TIMEOUT {
                let key = asked.call.key().unwrap_or_default();
                let got = match &outcome.error {
                    Some(error) => error.clone(),
                    None => shown(outcome.answer.as_ref()),
                };
                return Ok(Followed {
                    keys,
                    after_ms,
                    differs: Some(format!(
                        "{} has something else for {} keys: {got} for {key}, and not {}",
                        self.0.name,
                        different.len(),
                        shown(expected.as_ref())
                    )),
                });
            }

            left = different
                .into_iter()
                .map(|(asked, expected, _)| (asked, expected))
                .collect();
            time::sleep(RETRY_INTERVAL).await;
        }
    }
}

fn shown(answer: Option<&Answer>) -> String {
    match answer {
        Some(Answer::Value(Some(value))) => value.clone(),
        Some(Answer::Elements(elements)) => format!("[{}]", elements.join(", ")),
        Some(Answer::Value(None) | Answer::Page(_)) | None => "nothing".to_owned(),
    }
}
