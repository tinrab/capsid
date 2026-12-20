use std::time::Duration;

use capsid_error::Result;
use capsid_host::{BootTime, StateRoot};
use capsid_model::{AttemptId, standby::LEASE_MS, time::BootId};
use serde::{Deserialize, Serialize};

// Until when the attempts on this worker that another worker may take over run
// on. The worker writes them when the leader renews them, and the supervisor of
// each attempt pauses its VM when they have run out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Leases {
    boot_id: BootId,

    until_ms: u64,

    attempts: Vec<AttemptId>,
}

impl Leases {
    // `sent` is when the worker sent the heartbeat that the leader answered with
    // `attempts`. The leader takes the worker for silent from a later moment on.
    pub fn new(sent: &BootTime, attempts: Vec<AttemptId>) -> Self {
        Self {
            boot_id: sent.boot_id.clone(),
            until_ms: sent.ms.saturating_add(LEASE_MS),
            attempts,
        }
    }

    pub fn save(&self, root: &StateRoot) -> Result<()> {
        Ok(capsid_host::atomic_json(&root.leases(), self)?)
    }

    pub fn load(root: &StateRoot) -> Result<Option<Self>> {
        Ok(capsid_host::read_json_optional(&root.leases())?)
    }

    // How long `attempt` may run on.
    pub fn left(&self, attempt: AttemptId, now: &BootTime) -> Duration {
        if self.boot_id != now.boot_id || !self.attempts.contains(&attempt) {
            return Duration::ZERO;
        }
        Duration::from_millis(self.until_ms.saturating_sub(now.ms))
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_lease_counts_from_the_heartbeat_and_is_for_the_attempts_it_names() -> Result {
        let sent = capsid_host::boot_time()?;
        let (named, other) = (AttemptId::new(), AttemptId::new());
        let leases = Leases::new(&sent, vec![named]);
        let at = |ms| BootTime {
            ms: sent.ms + ms,
            ..sent.clone()
        };
        assert_eq!(leases.left(named, &sent), Duration::from_millis(LEASE_MS));
        assert_eq!(leases.left(named, &at(LEASE_MS - 1)).as_millis(), 1);
        assert_eq!(leases.left(named, &at(LEASE_MS)), Duration::ZERO);
        assert_eq!(leases.left(other, &sent), Duration::ZERO);

        let rebooted = BootTime {
            boot_id: "another boot".into(),
            ms: 0,
        };
        assert_eq!(leases.left(named, &rebooted), Duration::ZERO);
        Ok(())
    }
}
