use std::{str::FromStr, time::Duration};

use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::Launch;

use crate::cli::parse;

const NEVER: &str = "never";

const USUAL_DELAY: Duration = Duration::from_mins(10);

// When a sandbox that somebody drives call by call sleeps between them.
#[derive(Clone, Copy)]
pub(crate) enum SleepAfter {
    Idle(Duration),
    Never,
}

impl FromStr for SleepAfter {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == NEVER {
            return Ok(Self::Never);
        }
        parse::duration(value).map(Self::Idle)
    }
}

// The `sleep_after_ms` of such a sandbox, which without a choice is the usual
// one if it can sleep at all.
pub(crate) fn after_ms(chosen: Option<SleepAfter>, launch: &Launch) -> Option<u64> {
    let delay = match chosen {
        Some(SleepAfter::Idle(delay)) => Some(delay),
        Some(SleepAfter::Never) => None,
        None => {
            let sleeps = launch.runtime.saves() && launch.resources.gpu.is_none();
            sleeps.then_some(USUAL_DELAY)
        }
    };
    delay.map(millis)
}
