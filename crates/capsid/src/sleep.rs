use std::time::Duration;

use capsid_core::millis;
use capsid_model::{Launch, change::Delay};

const USUAL_DELAY: Duration = Duration::from_mins(10);

// The `sleep_after_ms` of a sandbox that somebody drives call by call, which
// without a choice is the usual one if it can sleep at all.
pub(crate) fn after_ms(chosen: Option<Delay>, launch: &Launch) -> Option<u64> {
    chosen.map_or_else(
        || {
            let sleeps = launch.runtime.saves() && launch.resources.gpu.is_none();
            sleeps.then_some(millis(USUAL_DELAY))
        },
        Delay::ms,
    )
}
