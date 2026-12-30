use capsid_database::{Result, records, sql::Transactions};
use capsid_host::BootTime;
use capsid_model::{
    DesiredState, Instance, InstanceId, LeaseId,
    pool::{Arm, Lease, LeaseState},
    time::UnixMillis,
};
use serde::{Deserialize, Serialize};

use crate::{
    WorkerJournal,
    execution::{Intent, get_intent, save_changed},
};

const LIST_OPEN_LEASES: &str = "
    SELECT record FROM execution_intents
    WHERE json_extract(record, '$.lease.state.kind') IN ('held', 'arming')";

// A claim's lease with the end that this worker counts to; the wall clock's
// time in a held `state` is only for the caller.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HeldLease {
    arm: Arm,

    state: LeaseState,

    deadline: BootTime,
}

impl HeldLease {
    pub(crate) fn report(&self) -> Lease {
        Lease {
            lease: self.arm.lease,
            attempt: self.arm.attempt,
            renewal: self.arm.renewal,
            state: self.state.clone(),
        }
    }

    pub(crate) fn expired(&self) -> bool {
        self.state == LeaseState::Expired
    }

    fn start(arm: &Arm, state: LeaseState, uptime: &BootTime) -> Self {
        Self {
            arm: arm.clone(),
            state,
            deadline: uptime.after(arm.lease_ms),
        }
    }

    fn hold(arm: &Arm, uptime: &BootTime, now: UnixMillis) -> Self {
        let expires_at = now.after(arm.lease_ms);
        Self::start(arm, LeaseState::Held { expires_at }, uptime)
    }

    fn renewed_by(&self, arm: &Arm, uptime: &BootTime) -> bool {
        matches!(self.state, LeaseState::Held { .. })
            && self.arm.lease == arm.lease
            && self.arm.renewal < arm.renewal
            && !self.deadline.expired_by(uptime)
    }
}

// The lease after a command. The first claim that asks for an attempt keeps it:
// the answer to another one still names the first.
pub(crate) fn arm(
    held: Option<HeldLease>,
    arm: Option<&Arm>,
    instance: &Instance,
    uptime: &BootTime,
    now: UnixMillis,
) -> Option<HeldLease> {
    let Some(arm) = arm.filter(|arm| arm.attempt == instance.attempt) else {
        return held;
    };
    match held {
        None if !instance.serves_traffic() => {
            Some(HeldLease::start(arm, LeaseState::Refused, uptime))
        }
        None if !arm.settings.is_empty() || !instance.runs_as_changed() => {
            let state = LeaseState::Arming { waiting: None };
            Some(HeldLease::start(arm, state, uptime))
        }
        None => Some(HeldLease::hold(arm, uptime, now)),
        Some(held) if held.renewed_by(arm, uptime) => Some(HeldLease::hold(arm, uptime, now)),
        held => held,
    }
}

impl WorkerJournal {
    // Ends the leases whose time is over and asks for their sandboxes to stop,
    // whether or not a controller can be reached.
    pub fn expire_leases(&mut self, uptime: &BootTime) -> Result<()> {
        let open: Vec<Intent> = records::list(&self.connection, LIST_OPEN_LEASES, [])?;
        if !open.iter().any(|intent| over(intent, uptime)) {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for mut intent in records::list::<Intent>(&tx, LIST_OPEN_LEASES, [])? {
            if !over(&intent, uptime) {
                continue;
            }

            if let Some(held) = &mut intent.lease {
                held.state = LeaseState::Expired;
            }

            if intent.instance.desired == DesiredState::Running {
                intent.instance.desired = DesiredState::Stopped;
            }

            save_changed(&tx, &mut intent)?;
        }
        Ok(tx.commit()?)
    }

    // The claims whose settings the sandbox doesn't have yet.
    pub fn list_arming(&self) -> Result<Vec<(Instance, Arm)>> {
        let open: Vec<Intent> = records::list(&self.connection, LIST_OPEN_LEASES, [])?;
        Ok(open
            .into_iter()
            .filter(|intent| intent.instance.desired == DesiredState::Running)
            .filter_map(|intent| {
                let held = intent.lease?;
                matches!(held.state, LeaseState::Arming { .. })
                    .then_some((intent.instance, held.arm))
            })
            .collect())
    }

    // Starts the lease once the sandbox has the claim's settings, or records what
    // it waits for.
    pub fn observe_arming(
        &mut self,
        id: InstanceId,
        lease: LeaseId,
        waiting: Option<String>,
        uptime: &BootTime,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let Some(mut intent) = get_intent(&tx, id)? else {
            return Ok(());
        };
        let Some(held) = &mut intent.lease else {
            return Ok(());
        };
        let LeaseState::Arming { waiting: known } = &held.state else {
            return Ok(());
        };
        if held.arm.lease != lease || waiting.is_some() && *known == waiting {
            return Ok(());
        }

        if waiting.is_some() {
            held.state = LeaseState::Arming { waiting };
        } else {
            *held = HeldLease::hold(&held.arm, uptime, now);
        }

        save_changed(&tx, &mut intent)?;
        Ok(tx.commit()?)
    }

    pub fn lease_expired(&self, id: InstanceId) -> Result<bool> {
        Ok(get_intent(&self.connection, id)?
            .and_then(|intent| intent.lease)
            .is_some_and(|held| held.expired()))
    }
}

fn over(intent: &Intent, uptime: &BootTime) -> bool {
    intent
        .lease
        .as_ref()
        .is_some_and(|held| held.deadline.expired_by(uptime))
}
