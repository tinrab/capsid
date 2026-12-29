use std::num::NonZeroU64;

use capsid_error::{Error, Result};
use capsid_model::AgentTag;
use capsid_protocol::ContentDigest;

// The rules every repeated report to a controller follows: relay polls, proxy
// route polls, and worker heartbeats. `what` names the reporter in errors.

// Generations are stored as SQLite integers.
pub fn generation_fits(agent: AgentTag) -> bool {
    i64::try_from(agent.generation.get()).is_ok()
}

// Whether `request` comes from a newer agent than `previous`. An older
// generation, or another agent with the same generation, is superseded.
pub fn newer_agent(previous: AgentTag, request: AgentTag, what: &str) -> Result<bool> {
    if request.generation < previous.generation
        || request.generation == previous.generation && request != previous
    {
        return Err(Error::conflict(format!("{what} agent is superseded")));
    }
    Ok(request != previous)
}

pub fn first_sequence(sequence: NonZeroU64, what: &str) -> Result<()> {
    if sequence != NonZeroU64::MIN {
        return Err(Error::conflict(format!(
            "{what} poll must start at sequence one"
        )));
    }
    Ok(())
}

// Whether a poll repeats the last accepted one, which it must do unchanged;
// otherwise it must be the next in sequence.
pub fn repeated(
    previous: NonZeroU64,
    previous_sha: &ContentDigest,
    sequence: NonZeroU64,
    sha: &ContentDigest,
    what: &str,
) -> Result<bool> {
    if sequence == previous {
        if sha != previous_sha {
            return Err(Error::conflict(format!(
                "{what} poll retry changed its contents"
            )));
        }
        return Ok(true);
    }

    if previous.checked_add(1) != Some(sequence) {
        return Err(Error::conflict(format!(
            "{what} poll sequence is not consecutive"
        )));
    }
    Ok(false)
}
