use std::time::Duration;

use capsid_attempt::local_channel;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_model::{Instance, pool::Arm, time::UnixMillis};
use capsid_protocol::{GuestAction, GuestResult, reason};

use crate::Worker;

const ARM_TIMEOUT: Duration = Duration::from_secs(2);

const CLOSING: &str = "closing the network of the sandbox";

impl Worker {
    // Hands claimed pool members the settings of their claims.
    pub(crate) fn arm_claims(&mut self) -> Result<()> {
        for (instance, arm) in self.journal.list_arming()? {
            let waiting = self
                .arm_claim(&instance, &arm)
                .unwrap_or_else(|error| Some(reason::of(&error)));
            let now = capsid_host::boot_time()?;
            self.journal.observe_arming(
                instance.id,
                arm.lease,
                waiting,
                &now,
                UnixMillis::now(),
            )?;
        }
        Ok(())
    }

    // What the sandbox still waits for, if anything.
    fn arm_claim(&self, instance: &Instance, arm: &Arm) -> Result<Option<String>> {
        if fault::simulated(&self.root) {
            return Ok(None);
        }

        // Nothing of the claim is in the sandbox while it still has a network
        // that the claim refuses.
        if !instance.runs_as_changed() {
            return Ok(Some(CLOSING.to_owned()));
        }

        if arm.settings.is_empty() {
            return Ok(None);
        }

        let answer = local_channel(&self.root, instance)?.request_timeout(
            instance.attempt,
            &arm.lease.to_string(),
            GuestAction::Arm {
                settings: Box::new(arm.settings.clone()),
            },
            ARM_TIMEOUT,
        )?;
        match answer {
            GuestResult::Accepted => Ok(None),
            GuestResult::CredentialsPending { message } => Ok(Some(message)),
            _ => Err(Error::unexpected_reply("the guest agent")),
        }
    }
}
