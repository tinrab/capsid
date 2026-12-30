use std::{
    collections::BTreeSet,
    thread,
    time::{Duration, Instant},
};

use capsid_attempt::{Snapshot, StopIntent, SupervisorConfig};
use capsid_core::{ErrorReport, IgnoreNotFound, diagnostic, millis};
use capsid_error::Result;
use capsid_host::{BootTime, Entries, StateRoot, remove_synced, systemd::Units};
use capsid_model::{
    AttemptId,
    time::{BootId, UnixMillis},
};
use capsid_protocol::lifecycle::MAX_STOP_GRACE_MS;
use capsid_runtime::Purpose;
use capsid_task::{Invocation, Task};
use serde::{Deserialize, Serialize};

const POLL_INTERVAL: Duration = Duration::from_millis(500);

// How long the host waits for the leader to say what falls asleep, before it
// stops everything itself.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(15);

// What supervisors get beyond the grace of their programs.
const FLUSH_MARGIN: Duration = Duration::from_secs(30);

// The manager of a user's services gives all of them two minutes to end.
const USER_SLEEP_TIMEOUT: Duration = Duration::from_secs(45);

// Until when what runs on a host that goes down may fall asleep.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Departure {
    boot_id: BootId,

    until_ms: u64,
}

// What the leader said last of the attempts that won't fall asleep.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Answer {
    boot_id: BootId,

    at_ms: u64,

    ending: BTreeSet<AttemptId>,
}

// How long what runs here may take to fall asleep when the host goes down.
pub fn sleep_timeout(units: &Units, wanted: Duration) -> Duration {
    match units {
        Units::System => wanted,
        Units::User { .. } => wanted.min(USER_SLEEP_TIMEOUT),
    }
}

// Has the host emptied before it goes down, from now on.
pub(crate) fn prepare(root: &StateRoot, units: &Units, wanted: Duration) -> Result<()> {
    // What an earlier daemon left in this boot, whose shutdown didn't happen.
    remove_synced(&root.leaving()).ignore_not_found()?;
    remove_synced(&root.leaving_answer()).ignore_not_found()?;
    let timeout = sleep_timeout(units, wanted);
    let leave = Invocation::new(
        root,
        Task::Leave {
            timeout_ms: millis(timeout),
        },
    );
    let limit = timeout + Duration::from_millis(MAX_STOP_GRACE_MS) + 2 * FLUSH_MARGIN;
    Ok(units.run_at_shutdown(root, &capsid_task::executable()?, &leave.args(), limit)?)
}

// How long is left for that, on a host that goes down.
pub(crate) fn left(root: &StateRoot) -> Result<Option<Duration>> {
    let Some(departure) = capsid_host::read_json_optional::<Departure>(&root.leaving())? else {
        return Ok(None);
    };
    let now = capsid_host::boot_time()?;
    Ok((departure.boot_id == now.boot_id)
        .then(|| Duration::from_millis(departure.until_ms.saturating_sub(now.ms))))
}

// `sent` is when the worker sent the heartbeat that the leader answered.
pub(crate) fn answered(root: &StateRoot, sent: &BootTime, ending: &[AttemptId]) -> Result<()> {
    let answer = Answer {
        boot_id: sent.boot_id,
        at_ms: sent.ms,
        ending: ending.iter().copied().collect(),
    };
    Ok(capsid_host::atomic_json(&root.leaving_answer(), &answer)?)
}

// Tells the worker that the host goes down, and waits until nothing runs here
// any more. Systemd runs it whenever it stops the unit, so it does nothing while
// the host stays up.
pub fn leave(root: &StateRoot, timeout: Duration) -> Result<()> {
    if !Units::find(capsid_host::runtime_mode()?)?.is_stopping()? {
        return Ok(());
    }

    let started = capsid_host::boot_time()?;
    let until_ms = started.ms.saturating_add(millis(timeout));
    capsid_host::atomic_json(
        &root.leaving(),
        &Departure {
            boot_id: started.boot_id,
            until_ms,
        },
    )?;
    let mut gives_up = None;
    loop {
        let running = running(root, &started.boot_id)?;
        if running.is_empty() {
            return Ok(());
        }

        let now = capsid_host::boot_time()?.ms;
        let answer = capsid_host::read_json_optional::<Answer>(&root.leaving_answer())?
            .filter(|answer| answer.boot_id == started.boot_id);
        let heard_ms = answer.as_ref().map_or(started.ms, |answer| answer.at_ms);
        let everything = now >= until_ms || now.saturating_sub(heard_ms) >= millis(ANSWER_TIMEOUT);
        for config in &running {
            let named = answer
                .as_ref()
                .is_some_and(|answer| answer.ending.contains(&config.attempt));
            if (everything || named)
                && let Err(error) = stop(root, config)
            {
                diagnostic::error!("stopping attempt {}: {}", config.attempt, error.report());
            }
        }

        if everything {
            let grace_ms = running.iter().map(grace_ms).max().unwrap_or_default();
            let gives_up = gives_up.get_or_insert_with(|| {
                Instant::now() + Duration::from_millis(grace_ms) + FLUSH_MARGIN
            });
            if *gives_up <= Instant::now() {
                diagnostic::warning!("{} attempts did not end in time", running.len());
                return Ok(());
            }
        }

        thread::sleep(POLL_INTERVAL);
    }
}

fn running(root: &StateRoot, boot: &BootId) -> Result<Vec<SupervisorConfig>> {
    let mut running = Vec::new();
    for (attempt, _) in capsid_host::named_entries::<AttemptId>(&root.attempts(), Entries::Skip)? {
        let config = live(root, attempt, boot).unwrap_or_else(|error| {
            diagnostic::error!("reading attempt {attempt}: {}", error.report());
            None
        });
        running.extend(config);
    }
    Ok(running)
}

fn live(root: &StateRoot, attempt: AttemptId, boot: &BootId) -> Result<Option<SupervisorConfig>> {
    let Some(snapshot) = Snapshot::load(root, attempt)? else {
        return Ok(None);
    };
    if !snapshot.live(boot)? {
        return Ok(None);
    }

    let config = SupervisorConfig::load(root, attempt)?;
    Ok(matches!(config.purpose, Purpose::Application).then_some(config))
}

fn grace_ms(config: &SupervisorConfig) -> u64 {
    config.spec.process.stop_grace_ms
}

// A supervisor that captures its sandbox ends that first.
fn stop(root: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    let path = root.attempt(config.attempt).stop();
    if path.try_exists()? {
        return Ok(());
    }

    let intent = StopIntent {
        requested_at: UnixMillis::now(),
        grace_ms: grace_ms(config),
        by_host: true,
    };
    Ok(capsid_host::atomic_json(&path, &intent)?)
}
